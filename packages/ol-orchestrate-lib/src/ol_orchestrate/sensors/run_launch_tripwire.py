"""Report runs that look like someone launching code through the run launcher.

TagRestrictedK8sRunLauncher refuses a run whose tags or run config change its
pod, but the attempt is still worth a page: nothing in our jobs sets those
fields, so a run that does was made by hand against the GraphQL API. This reads
every new run from run storage, whatever its status, and reports to Sentry:

- at level fatal, a run whose tags or run config set pod fields the launcher
  refuses (command, args, image, env, service account, volumes and the rest);
- at level warning, a root run with no schedule, sensor, backfill, automation
  or user tag, which is how a run launched straight from the API looks (so is a
  run launched from the UI's launchpad);
- at level warning, a burst of runs failing with START_TIMEOUT, which is what a
  run whose command was replaced does once its pod never reports in.

Every event carries the ``security_tripwire`` tag, which the Sentry alert rule
that pages on-call through Rootly matches on.

Register from one code location only (delivery), like failure_notification.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import sentry_sdk
from dagster import (
    DagsterRunStatus,
    DefaultSensorStatus,
    RunsFilter,
    SensorEvaluationContext,
    SkipReason,
    sensor,
)
from dagster._core.storage.dagster_run import DagsterRun

from ol_orchestrate.lib.constants import DAGSTER_ENV
from ol_orchestrate.lib.k8s_run_launcher import (
    disallowed_executor_config,
    disallowed_tag_k8s_config,
)
from ol_orchestrate.sensors.failure_notification import (
    FAILURE_REASON_TAG,
    START_TIMEOUT_REASON,
)

SENTRY_TRIPWIRE_TAG = "security_tripwire"
POD_OVERRIDE = "run_pod_override"
NO_PROVENANCE = "run_without_provenance"
START_TIMEOUT_BURST = "start_timeout_burst"

# Tags a run gets from whatever created it. "user" is what Dagster+ sets; on
# this deployment any GraphQL caller can set it, so its presence proves nothing,
# and a retry carries dagster/parent_run_id.
PROVENANCE_TAGS = frozenset(
    {
        "dagster/schedule_name",
        "dagster/sensor_name",
        "dagster/backfill",
        "dagster/parent_run_id",
        "dagster/from_automation_condition",
        "dagster/auto_materialize",
        "user",
    }
)

START_TIMEOUT_WINDOW = timedelta(minutes=15)
START_TIMEOUT_BURST_SIZE = 5
# Run storage key for when the last burst was reported, so one burst is one event.
START_TIMEOUT_REPORTED_KEY = "ol/tripwire/start_timeout_burst_reported_at"

RUNS_PER_TICK = 500

K8S_CONFIG_TAG = "dagster-k8s/config"
# Tag keys and the fields named in a finding come from the caller, so their
# length in a Sentry event is capped.
MAX_DETAIL_LENGTH = 500
MAX_TAG_KEY_LENGTH = 200
# sentry_sdk's transport queue holds 100 events and drops what doesn't fit, so a
# tick flushes before it has queued that many.
SENTRY_FLUSH_EVERY = 50
SENTRY_FLUSH_TIMEOUT_SECONDS = 10.0


@dataclass(frozen=True)
class Finding:
    """One reason a run looks like it was launched to run someone's code."""

    kind: str
    level: str
    detail: str


def run_findings(tags: Mapping[str, str], run_config: Mapping) -> list[Finding]:
    """List what about a run's tags and run config should be reported.

    :param tags: The run's tags.
    :param run_config: The run's run config.
    :returns: The findings, empty for a run that looks ordinary.
    :rtype: list[Finding]
    """
    findings = []
    try:
        pod_fields = disallowed_tag_k8s_config(tags) + disallowed_executor_config(
            run_config
        )
    except Exception as error:  # noqa: BLE001
        # Both come from the caller. One that doesn't parse or validate must be
        # reported, not raised: a raise would stop the tick before the cursor
        # moves, on the same run every tick, and nothing after it would report.
        pod_fields = [f"unparseable pod config ({type(error).__name__})"]
    if pod_fields:
        findings.append(
            Finding(POD_OVERRIDE, "fatal", ", ".join(pod_fields)[:MAX_DETAIL_LENGTH])
        )
    if not PROVENANCE_TAGS & set(tags):
        findings.append(
            Finding(NO_PROVENANCE, "warning", "no schedule, sensor or user tag")
        )
    return findings


def no_provenance_summary(runs: Sequence[DagsterRun]) -> Finding:
    """Report a tick's root runs with no provenance as one finding.

    One event a tick rather than one a run, so a busy launchpad can't fill the
    Sentry transport queue ahead of a fatal finding.

    :param runs: The runs with no provenance tag.
    :returns: The finding.
    :rtype: Finding
    """
    listed = ", ".join(f"{run.job_name} ({run.run_id})" for run in runs)
    return Finding(
        NO_PROVENANCE,
        "warning",
        f"{len(runs)} root runs with no schedule, sensor or user tag: {listed}"[
            :MAX_DETAIL_LENGTH
        ],
    )


def report(finding: Finding, run: DagsterRun | None = None) -> None:
    """Send one finding to Sentry, with the run's tag keys when there is a run.

    :param finding: What to report.
    :param run: The run it is about, if any.
    """
    with sentry_sdk.new_scope() as scope:
        scope.set_tag(SENTRY_TRIPWIRE_TAG, finding.kind)
        scope.set_tag("dagster_env", DAGSTER_ENV)
        if run is not None:
            scope.set_tag("dagster_run_id", run.run_id)
            scope.set_tag("dagster_job", run.job_name)
            # Keys only: a refused dagster-k8s/config value can carry env values
            # such as credentials. The run id finds the whole run in Dagster.
            scope.set_context(
                "dagster_run",
                {"tag_keys": sorted(key[:MAX_TAG_KEY_LENGTH] for key in run.tags)},
            )
        fingerprint = [SENTRY_TRIPWIRE_TAG, finding.kind, DAGSTER_ENV]
        if finding.kind == POD_OVERRIDE and run is not None:
            # One issue per attempt, so each one is a new issue and pages, where
            # a shared issue already open or resolved might not.
            fingerprint.append(run.run_id)
        scope.fingerprint = fingerprint
        about = f" {run.job_name} ({run.run_id})" if run is not None else ""
        sentry_sdk.capture_message(
            f"Dagster {DAGSTER_ENV} {finding.kind}:{about} {finding.detail}",
            level=finding.level,
        )


def start_timeout_burst(
    failed_at: Sequence[datetime], now: datetime, last_reported: datetime | None
) -> Finding | None:
    """Report enough START_TIMEOUT failures in one window, once per window.

    :param failed_at: When each recent START_TIMEOUT run last changed.
    :param now: The current time.
    :param last_reported: When a burst was last reported, if ever.
    :returns: The finding, or None when there is no new burst.
    :rtype: Finding | None
    """
    window_start = now - START_TIMEOUT_WINDOW
    count = sum(1 for at in failed_at if at >= window_start)
    if count < START_TIMEOUT_BURST_SIZE:
        return None
    if last_reported is not None and last_reported >= window_start:
        return None
    return Finding(
        START_TIMEOUT_BURST,
        "warning",
        f"{count} runs failed with START_TIMEOUT in the last "
        f"{START_TIMEOUT_WINDOW.seconds // 60} minutes",
    )


@sensor(
    name="run_launch_tripwire",
    minimum_interval_seconds=60,
    default_status=DefaultSensorStatus.RUNNING,
    description=(
        "Reports to Sentry every new run whose tags or run config set pod fields "
        "the run launcher refuses, root runs with no schedule, sensor or user "
        "tag, and bursts of START_TIMEOUT failures."
    ),
)
def run_launch_tripwire(context: SensorEvaluationContext) -> SkipReason:
    """Check the runs created since the last tick."""
    instance = context.instance
    if context.cursor is None:
        # Start from now: checking every run ever made would report history.
        latest = instance.get_run_records(limit=1)
        context.update_cursor(latest[0].dagster_run.run_id if latest else "")
        return SkipReason("Started from the most recent run")

    records = instance.get_run_records(
        limit=RUNS_PER_TICK, ascending=True, cursor=context.cursor or None
    )
    if not records and context.cursor and not instance.has_run(context.cursor):
        # Storage finds runs after the cursor run by its row id, so once that
        # run is deleted (by retention, when no run has come in since) nothing
        # ever matches again. Start over from the newest run.
        latest = instance.get_run_records(limit=1)
        context.update_cursor(latest[0].dagster_run.run_id if latest else "")
        context.log.warning("Cursor run %s is gone; restarted", context.cursor)
    unprovenanced = []
    reported = 0
    for record in records:
        run = record.dagster_run
        for finding in run_findings(run.tags, run.run_config):
            if finding.kind == NO_PROVENANCE:
                unprovenanced.append(run)
                continue
            report(finding, run)
            reported += 1
            if reported % SENTRY_FLUSH_EVERY == 0:
                sentry_sdk.flush(timeout=SENTRY_FLUSH_TIMEOUT_SECONDS)
    if unprovenanced:
        report(no_provenance_summary(unprovenanced))
        reported += 1
    if records:
        context.update_cursor(records[-1].dagster_run.run_id)

    now = datetime.now(tz=UTC)
    timed_out = instance.get_run_records(
        filters=RunsFilter(
            statuses=[DagsterRunStatus.FAILURE],
            tags={FAILURE_REASON_TAG: START_TIMEOUT_REASON},
            updated_after=now - START_TIMEOUT_WINDOW,
        )
    )
    stored = instance.run_storage.get_cursor_values({START_TIMEOUT_REPORTED_KEY})
    last_reported = (
        datetime.fromisoformat(stored[START_TIMEOUT_REPORTED_KEY])
        if START_TIMEOUT_REPORTED_KEY in stored
        else None
    )
    burst = start_timeout_burst(
        [record.update_timestamp for record in timed_out], now, last_reported
    )
    if burst is not None:
        report(burst)
        instance.run_storage.set_cursor_values(
            {START_TIMEOUT_REPORTED_KEY: now.isoformat()}
        )
        reported += 1

    sentry_sdk.flush(timeout=SENTRY_FLUSH_TIMEOUT_SECONDS)
    return SkipReason(f"Checked {len(records)} new runs, reported {reported}")


RUN_LAUNCH_TRIPWIRE_SENSORS = [run_launch_tripwire]
