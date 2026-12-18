"""Deployment-wide failure notification.

Three sensors: a run failure sensor that watches every code location and reports
each failure to both Sentry and Slack, an asset check sensor that announces the
check failures no failed run reports, and a freshness sensor that announces each
asset whose freshness policy turns FAIL.

Sentry and Slack live in one sensor on purpose: Sentry is captured first so the
Slack message can carry the resulting event ID, which is what turns a
notification into something you can actually go and look up.

Register these from exactly ONE code location (``delivery``, per issue #2260).
``monitor_all_code_locations=True`` watches the whole deployment from wherever
it is registered, so a second registration reports every failure twice.
"""

import re
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any
from urllib.parse import quote

import sentry_sdk
from dagster import (
    AssetCheckSeverity,
    BoolMetadataValue,
    DagsterEventType,
    DagsterRun,
    DefaultSensorStatus,
    EventRecordsFilter,
    FloatMetadataValue,
    IntMetadataValue,
    MarkdownMetadataValue,
    MetadataValue,
    RunFailureSensorContext,
    SensorEvaluationContext,
    TextMetadataValue,
    TimestampMetadataValue,
    UrlMetadataValue,
    run_failure_sensor,
    sensor,
)
from slack_sdk import WebClient

from ol_orchestrate.lib.constants import DAGSTER_ENV, VAULT_ADDRESS
from ol_orchestrate.lib.failed_partitions import (
    FAILED_PARTITION_CHECK_NAME,
    FAILED_PARTITION_JOB_NAME,
)
from ol_orchestrate.lib.sentry import (
    INTERRUPTION_ERRORS,
    PARTITION_NAME_TAG,
    failure_fingerprint,
)
from ol_orchestrate.lib.utils import authenticate_vault

# Dagster's own run tag. Hardcoded rather than imported: the constant lives in
# dagster._core.storage.tags, which is private, but the tag string itself is
# stable and documented.
RETRY_NUMBER_TAG = "dagster/retry_number"

# Also Dagster's own: why a run failed (a RunFailureReason value), and the run
# the retry daemon created to retry it.
FAILURE_REASON_TAG = "dagster/failure_reason"
AUTO_RETRY_RUN_ID_TAG = "dagster/auto_retry_run_id"

# Key prefix, in the same run storage table as the Slack windows below, for the
# runs this sensor has reported. Not a run tag: Dagster writes a run's tags back
# whole with no lock, so tagging here could drop the retry daemon's tag.
REPORTED_RUN_KEY_PREFIX = "ol/run_failure_reported/"

# RunFailureReason.START_TIMEOUT's value, which run monitoring records for a run
# whose worker never started.
START_TIMEOUT_REASON = "START_TIMEOUT"

# What a run that ran out of resume attempts is reported as. Its step failures
# are all interruptions, or there are none, so without a type of its own it
# would be titled and grouped as DagsterExecutionInterruptedError (which reads
# as the code's fault) or as a run with no step failure.
RESUMES_EXHAUSTED = "RunResumesExhausted"

# What an interrupted run that failed with resume attempts left is reported as.
# See failure_to_report for what fails such a run.
RUN_NOT_RESUMED = "RunNotResumed"

# The step key a failure of the whole run is reported and fingerprinted under.
RUN_STEP_KEY = "run"

# RunFailureReason.STEP_FAILURE's value, which the run worker records when it
# fails a run because steps failed. Compared as the value because dagster does
# not export RunFailureReason.
STEP_FAILURE_REASON = "STEP_FAILURE"

# FreshnessState values, compared as values because dagster does not export
# FreshnessState (it is a str enum, so the comparison holds).
FRESHNESS_FAIL_STATE = "FAIL"
FRESHNESS_NOT_APPLICABLE_STATE = "NOT_APPLICABLE"

# How far back a freshness sensor with no cursor yet starts reading. Covers the
# gap between the lakehouse and delivery rollouts; see first_freshness_cursor.
FRESHNESS_FIRST_TICK_LOOKBACK_SECONDS = 24 * 60 * 60

DAGSTER_URL_BY_ENV = {
    "dev": "http://localhost:3000",
    "ci": "https://pipelines-ci.odl.mit.edu",
    "qa": "https://pipelines-qa.odl.mit.edu",
    "production": "https://pipelines.odl.mit.edu",
}
dagster_url = DAGSTER_URL_BY_ENV[DAGSTER_ENV]

# QA and CI failures are noise in the channel the team watches for production
# breakage, so each environment gets its own.
SLACK_CHANNEL_BY_ENV = {
    "dev": "#notifications-data-platform-dev",
    "ci": "#notifications-data-platform-ci",
    "qa": "#notifications-data-platform-qa",
    "production": "#notifications-data-platform",
}
slack_channel = SLACK_CHANNEL_BY_ENV[DAGSTER_ENV]

# How many check evaluation events one tick of a check sensor reads. A backlog
# larger than this drains over later ticks via the cursor. Almost every
# evaluation is a dbt test (dagster-dbt makes each one an asset check), and at
# the earlier 49 per 5-minute tick (14,112 a day) the sensors fell behind for
# good: on 2026-10-20 the OpenMetadata push was writing evaluations from 46
# hours earlier.
CHECK_EVALUATIONS_PER_TICK = 500

# Capped at 49, not 50: asset_check_failure_message adds one header block on
# top of one detail block per failure, and Slack rejects a chat.postMessage over
# 50 blocks.
MAX_FAILURES_PER_MESSAGE = 49

# The same 50-block limit for error_message. Its other blocks are the header, the
# job, the count of steps left out, the repeat count, the Sentry event and the
# link to the run.
MAX_STEP_FAILURES_PER_MESSAGE = 44

# Metadata dagster-dbt stamps on every check evaluation it builds from a dbt
# result. Matched as a set: any one of these keys can occur on a hand-written
# check, but the three together identify the evaluation as dbt's.
DBT_PROVENANCE_KEYS = frozenset({"unique_id", "invocation_id", "status"})

MAX_SLACK_TEXT_LENGTH = 3000
# Leaves room for the surrounding header and step key within Slack's limit.
MAX_SLACK_ERROR_LENGTH = 2900

# How much of the serialized step error travels on a sensor-reported Sentry
# event. That path reports through capture_message, which carries no exception
# and therefore no traceback, so without this the issue names the job and
# nothing else. Bounded because the SDK trims only transaction span
# descriptions against MAX_EVENT_BYTES (10**6, sentry_sdk/serializer.py) and
# never an error event's contexts, while an event over that size is discarded
# whole at ingest. An unbounded traceback would cost the event, not the field.
MAX_SENTRY_ERROR_LENGTH = 8192


def truncate_text(text: str, max_length: int = MAX_SLACK_TEXT_LENGTH) -> str:
    """Truncate text to maximum length with ellipsis."""
    if len(text) > max_length:
        return text[: max_length - 3] + "..."
    return text


DBT_ERROR_MARKER = "dagster_dbt.errors.DagsterDbtCliRuntimeError"
DBT_LOG_PREAMBLE = "Errors parsed from dbt logs:\n\n"
# dbt's per-node result line. Both terminal states count: a test that could not
# run logs ERROR ("46 of 65 ERROR accepted_values_foo"), a test whose assertion
# was violated logs FAIL with its row count ("46 of 65 FAIL 12 not_null_foo").
DBT_FAILED_NODE_RE = re.compile(r"^\d+ of \d+ (?:ERROR|FAIL)\b", re.MULTILINE)


def count_dbt_failures(dbt_log_msg: str) -> int:
    """How many dbt nodes failed, counted before any truncation.

    The log is cut at MAX_SLACK_ERROR_LENGTH, so a run failing more nodes than
    fit would otherwise read as though the ones that fit were all of them.
    """
    return len(DBT_FAILED_NODE_RE.findall(dbt_log_msg))


def get_exception(text: str, substring: str = "\n\nStack Trace:") -> str:
    """Extract and format exception from error text."""
    index = text.find(substring)
    # Pull out dbt errors
    dbt_error = text.find(DBT_ERROR_MARKER)
    if dbt_error != -1:
        # Skip exactly the preamble. This used to add a hardcoded 34 against a
        # 30-character marker, which ate the first four characters of every dbt
        # error -- "Model x failed" arrived as "l x failed".
        dbt_log_index = text.find(DBT_LOG_PREAMBLE) + len(DBT_LOG_PREAMBLE)
        dbt_log_msg = text[dbt_log_index:index] if index != -1 else text[dbt_log_index:]
        failed = count_dbt_failures(dbt_log_msg)
        header = f"*DBT Error* ({failed} failed):" if failed else "*DBT Error:*"
        body = truncate_text(dbt_log_msg, MAX_SLACK_ERROR_LENGTH)
        return f"{header}\n```{body}```"
    else:
        # Return full text if substring not found
        body = truncate_text(
            text[:index] if index != -1 else text, MAX_SLACK_ERROR_LENGTH
        )
        return f"*Error:*\n```{body}```"


def has_a_retry(instance: Any, run: DagsterRun) -> bool:
    """Whether the retry daemon created a retry of this run that still exists.

    Not read from ``dagster/will_retry``, which stays true when the daemon
    decides not to launch the retry.
    """
    retry_run_id = run.tags.get(AUTO_RETRY_RUN_ID_TAG)
    return retry_run_id is not None and instance.get_run_by_id(retry_run_id) is not None


def is_a_retried_start_timeout(instance: Any, run: DagsterRun) -> bool:
    """Whether the run's worker never started and a retry of it exists.

    Run pods are preemptible, so one can be evicted before its container starts.
    No user code ran and the retry is the recovery. A run the sensor reaches
    before its retry is created is reported.
    """
    return run.tags.get(FAILURE_REASON_TAG) == START_TIMEOUT_REASON and has_a_retry(
        instance, run
    )


def is_retry_of_a_reported_failure(instance: Any, run: DagsterRun) -> bool:
    """Whether an earlier attempt of this run already raised the alert.

    The deployment runs ``run_retries.max_retries: 3``, and the sensor fires per
    attempt, so a broken model would otherwise produce four identical alerts.

    Reporting the first attempt and skipping its retries is what bounds that to
    one. Skipping every attempt Dagster *might* retry -- what this used to do --
    bounded it to one only when the run kept failing: a transient failure that
    passed on retry had every attempt suppressed and was never reported at all.
    That is the common case for infrastructure races, which are exactly the
    failures worth seeing once.

    An attempt can also be skipped (a start timeout, or interrupted step pods),
    so a retry is suppressed only when ``mark_reported`` recorded an earlier
    attempt. If the chain breaks at a deleted run before one is found, the retry
    is reported: a duplicate is better than silence.
    """
    while int(run.tags.get(RETRY_NUMBER_TAG, 0)) > 0:
        key = REPORTED_RUN_KEY_PREFIX + str(run.parent_run_id)
        if instance.run_storage.get_cursor_values({key}).get(key):
            return True
        parent = instance.get_run_by_id(run.parent_run_id)
        if parent is None:
            return False
        run = parent
    return False


def mark_reported(instance: Any, run: DagsterRun) -> None:
    """Record that the run's failure was reported, for its retries to find."""
    instance.run_storage.set_cursor_values(
        {REPORTED_RUN_KEY_PREFIX + run.run_id: "true"}
    )


def is_the_last_retry(instance: Any, run: DagsterRun) -> bool:
    """Whether the run is an automatic retry with no retry of its own."""
    return int(run.tags.get(RETRY_NUMBER_TAG, 0)) > 0 and not has_a_retry(instance, run)


# Dagster wraps anything raised by user code in one of these before putting it
# on the step failure event, so the serialized error's cls_name is the wrapper
# rather than the exception the in-process hook saw. Sourced from the concrete
# subclasses of DagsterUserCodeExecutionError, plus RetryRequestedFromPolicy,
# which is not one of those but wraps the same way: an op with a RetryPolicy
# that exhausts its attempts serializes as
# ``RetryRequestedFromPolicy -> <the user's exception>`` while the hook still
# reports the user's exception. Several delivery assets carry a
# RetryPolicy, so this is a live path, not a hypothetical one. RetryRequested
# is the same shape from failures.retry_transient_errors: an exhausted retry
# serializes as ``RetryRequested -> <the transport error>``, and the hook
# unwraps it to the transport error.
DAGSTER_USER_CODE_WRAPPERS = frozenset(
    {
        "DagsterConfigMappingFunctionError",
        "DagsterExecutionHandleOutputError",
        "DagsterExecutionLoadInputError",
        "DagsterExecutionStepExecutionError",
        "DagsterResourceFunctionError",
        "DagsterTypeCheckError",
        "DagsterTypeLoadingError",
        "DagsterUserCodeExecutionError",
        "DagsterUserCodeLoadError",
        "RetryRequested",
        "RetryRequestedFromPolicy",
    }
)

# The wrapping is one level deep in practice. The bound only stops a malformed
# or self-referential cause chain from spinning.
MAX_ERROR_CAUSE_DEPTH = 5


def user_code_error_type(error: Any) -> str:
    """Name the exception the user's code raised, not Dagster's wrapper.

    A step that raises FileNotFoundError serializes as

        cls_name = "DagsterExecutionStepExecutionError"
        cause.cls_name = "FileNotFoundError"

    while the in-process hook records ``type(exception).__name__`` -- the
    FileNotFoundError. Fingerprinting on the un-unwrapped cls_name therefore
    never matched the hook, and every step failure raised two Sentry issues:
    one from the hook and one from this sensor. Unwrapping the wrapper
    recovers the name the hook used.
    """
    for _ in range(MAX_ERROR_CAUSE_DEPTH):
        cause = getattr(error, "cause", None)
        if cause is None or error.cls_name not in DAGSTER_USER_CODE_WRAPPERS:
            break
        error = cause
    return error.cls_name


def code_location_of(run: DagsterRun) -> str | None:
    """Which code location launched ``run``.

    This sensor monitors every code location, so the location cannot be a
    constant here the way it can inside a run worker. It used to be tagged as
    "data_platform" for every run regardless of origin, which named the sensor's
    own location rather than the one that broke.
    """
    if run.remote_job_origin is None:
        return None
    return run.remote_job_origin.repository_origin.code_location_origin.location_name


@dataclass(frozen=True)
class StepFailure:
    """What every reporting path needs to know about the failure, read once.

    ``RunFailureSensorContext.get_step_failure_events`` is a query against
    ``instance.get_records_for_run``, not an in-memory accessor, and it caches
    nothing. Each helper below calling it for itself cost ten event-log reads
    per evaluation of a sensor that fires once per failed run across every code
    location. The snapshot is built once and threaded through instead.

    ``error`` is the serialized error rather than its rendered text so an
    evaluation that never reports -- an interrupted worker, a suppressed
    repeat -- does not pay to build a traceback string it discards.
    """

    step_key: str
    error_type: str
    error: Any


def _step_failure_from(event: Any) -> StepFailure:
    error = getattr(event.event_specific_data, "error", None)
    return StepFailure(
        step_key=event.step_key,
        error_type=(user_code_error_type(error) if error is not None else None)
        or "run_failure",
        error=error,
    )


def step_failure_of(step_failure_events: Sequence[Any]) -> StepFailure | None:
    """Reduce a run's step failure events to the one its report is built from.

    Pure: the caller does the single read and passes the result in. A run that
    died without any step failure event -- OOM, eviction, a run monitoring
    timeout -- has none, and the in-process hook never ran for it either.

    The first failure that is not an interruption wins, so the run reads as
    interrupted only when every step failure is one: a run that monitoring
    resumed after its worker was killed carries the killed worker's
    DagsterExecutionInterruptedError ahead of any real failure.
    """
    failures = [_step_failure_from(event) for event in step_failure_events]
    if not failures:
        return None
    return next(
        (
            failure
            for failure in failures
            if failure.error_type not in INTERRUPTION_ERRORS
        ),
        failures[0],
    )


def sentry_fingerprint(
    context: RunFailureSensorContext, failure: StepFailure | None
) -> list[str]:
    """Build a fingerprint matching the one the in-process hook uses.

    Both paths delegate to ol_orchestrate.lib.sentry.failure_fingerprint. They
    have to produce the identical list for the same failure, or the two
    reporting paths raise two Sentry issues for every failure instead of
    collapsing into one.

    A run with no step failure has no exception class and no step, and the hook
    never ran for it, so there is nothing to align with. Those get their own
    grouping instead.
    """
    location = code_location_of(context.dagster_run)
    if failure is None:
        return failure_fingerprint(location, RUN_STEP_KEY, "run_failure")
    return failure_fingerprint(location, failure.step_key, failure.error_type)


def sentry_message(
    context: RunFailureSensorContext, failure: StepFailure | None
) -> str:
    """Title the issue after the defect rather than the launch path.

    Sentry titles a message event with its message, and this one used to be
    ``Dagster run failure: {job_name}``. Everything the automation sensor
    materializes runs as ``__ASSET_JOB``, so every such issue in the list read
    identically -- DAGSTER-2J reached 27,000 events without naming what broke.
    The exception type lived only inside the fingerprint, which the UI does not
    render.

    Formatted like an exception issue's title so a failure reads the same
    whichever path reported it.
    """
    if failure is None:
        return (
            f"Dagster run failed with no step failure: {context.dagster_run.job_name}"
        )
    # A failure reported against the whole run has no step to name.
    if failure.step_key == RUN_STEP_KEY:
        return f"{failure.error_type}: {context.dagster_run.job_name}"
    return f"{failure.error_type}: {failure.step_key}"


def sentry_failure_detail(
    context: RunFailureSensorContext, failure: StepFailure | None
) -> str:
    """Return the failure text a reader needs, trimmed to what Sentry will keep.

    The serialized step error carries the traceback the hook path would have
    attached as real frames. A run with no step failure has only the run's own
    failure message, which is what the Slack path falls back to as well.
    """
    error = failure.error if failure is not None else None
    detail = (
        error.to_string()
        if error is not None
        else (context.failure_event.message or "No detail available")
    )
    return truncate_text(detail, MAX_SENTRY_ERROR_LENGTH)


def is_an_interrupted_worker(failure: StepFailure | None) -> bool:
    """Whether this run died because its process was taken away.

    The ``drop_interruptions`` before_send in ol_orchestrate.lib.sentry reads
    ``exception.values``, which only an exception event carries. This sensor
    reports through ``capture_message``, so its events have no exception at all
    and sail straight past that filter -- meaning a SIGTERM'd worker was
    dropped on the hook path and reported on this one.

    The serialized step error is where the type survives, so the check has to
    happen here rather than in the shared filter.
    """
    return failure is not None and failure.error_type in INTERRUPTION_ERRORS


def resume_attempt_limit(instance: Any) -> int:
    """How many times run monitoring resumes a run, or 0 if it never does.

    Mirrors ``DagsterInstance.run_will_resume``, which checks that run
    monitoring is enabled before comparing the count against the maximum.
    """
    if not instance.run_monitoring_enabled:
        return 0
    return instance.run_monitoring_max_resume_run_attempts


def as_resumes_exhausted(failure: StepFailure | None) -> StepFailure:
    """Report a run that ran out of resumes as that, not as its interruption.

    A run whose workers all died without logging a step failure (SIGKILL or
    OOM each time) has no failure to relabel, so it is reported against the
    run, the same step key a run with no step failure is fingerprinted under.
    """
    if failure is None:
        return StepFailure(
            step_key=RUN_STEP_KEY, error_type=RESUMES_EXHAUSTED, error=None
        )
    return replace(failure, error_type=RESUMES_EXHAUSTED)


def failed_on_its_steps(failure_event: Any) -> bool:
    """Whether the run worker failed the run because its steps failed.

    A run worker that is itself interrupted never fails the run this way:
    ``ActiveExecution`` raises DagsterExecutionInterruptedError on exit, and
    ``execute_run_iterator`` handles that before it looks at failed steps. So a
    run whose step failures are all interruptions and that failed on its steps
    had its step processes or pods interrupted (a preempted or evicted step
    pod under k8s_job_executor) while the worker kept running.

    ``event_specific_data`` is None for a run failed by ``report_run_failed``
    without failure data, as the run monitoring daemon and the gRPC server do.
    """
    reason = getattr(failure_event.event_specific_data, "failure_reason", None)
    return reason is not None and reason.value == STEP_FAILURE_REASON


def failure_to_report(
    instance: Any,
    run_id: str,
    failure: StepFailure | None,
    *,
    failed_on_steps: bool,
) -> tuple[StepFailure | None, int] | None:
    """Return the failure to report and the run's resume count, or None to skip.

    A failure in user code reports as it is, with a count of 0. The rest are
    runs whose step failures are all interruptions, or that have none:

    - Interrupted step pods under a live worker (``failed_on_steps``): the
      preemption or eviction the skip exists for, whatever the resume count.
      The sensor still reports one that is the last retry of its chain.
    - Nothing resumes runs here (run monitoring off, as in dev): an interrupted
      worker is the deploy or drain the skip exists for. A run with no step
      failure reports as it is.
    - The resume count reached the limit: reported as RunResumesExhausted.
      Run 82b3d642 on 2026-11-03 lost workers to node drains until its
      attempts ran out. A run whose workers all died without logging a step
      failure is failed by the run monitoring daemon the same way ("surpassed
      the configured maximum attempts to resume"), so it is relabelled too.
    - Interrupted with attempts left: reported as RunNotResumed. Dagster does
      not fail an interrupted worker's run it will resume (it logs "not
      treating as failure because run will be resumed"), so something else
      failed it: a resumed worker interrupted during startup, before that check
      is in place (run 254815a2 on 2026-11-09), a resume launch that raised,
      or the max-runtime timeout. The run failure message is what says which,
      so the interruption traceback is dropped and Sentry falls back to it.

    Counting resumes is a second event-log read, paid only by an interrupted
    run or one with no step failure, and only where run monitoring resumes.
    """
    interrupted = is_an_interrupted_worker(failure)
    if failure is not None and not interrupted:
        return failure, 0
    if interrupted and failed_on_steps:
        return None
    limit = resume_attempt_limit(instance)
    if limit == 0:
        return None if interrupted else (failure, 0)
    resume_attempts = instance.count_resume_run_attempts(run_id)
    if resume_attempts >= limit:
        return as_resumes_exhausted(failure), resume_attempts
    if failure is not None:
        return (
            replace(failure, error_type=RUN_NOT_RESUMED, error=None),
            resume_attempts,
        )
    return None, 0


def capture_run_failure_to_sentry(
    context: RunFailureSensorContext, failure: StepFailure | None
) -> str | None:
    """Report a run failure to Sentry and return the event ID.

    Complements the in-process hook in ol_orchestrate.lib.sentry. That hook has
    better fidelity but cannot run when the process itself dies -- an OOM-killed
    run worker, a pod reaped by run monitoring, or a failure during run startup
    before any step executed. Those only ever surface here.
    """
    if not sentry_sdk.get_client().is_active():
        return None

    run = context.dagster_run
    step_key = failure.step_key if failure else RUN_STEP_KEY
    error_type = failure.error_type if failure else "run_failure"

    with sentry_sdk.new_scope() as scope:
        scope.set_tag("dagster_job", run.job_name)
        scope.set_tag("dagster_step", step_key)
        scope.set_tag("dagster_run_id", run.run_id)
        scope.set_tag("dagster_code_location", code_location_of(run) or "unknown")
        # Matches the hook's tag, which reads the same run tag. Without it a
        # partitioned asset's issue names everything except the one identifier
        # you need to go and look at the failure.
        scope.set_tag("dagster_partition", run.tags.get(PARTITION_NAME_TAG, "none"))
        scope.set_tag("captured_by", "sensor")
        # The hook path puts the exception type in the event itself. This one
        # reports through capture_message, which has no exception, so the type
        # has to be carried explicitly or it exists only inside the fingerprint
        # -- where nothing in the Sentry UI will show it, and no search can
        # filter on it.
        scope.set_tag("dagster_exception_type", error_type)
        scope.set_context(
            "dagster_step_failure",
            {
                "step_key": step_key,
                "exception_type": error_type,
                "error": sentry_failure_detail(context, failure),
            },
        )
        scope.set_context(
            "dagster_run",
            {
                "run_id": run.run_id,
                "job_name": run.job_name,
                "run_url": f"{dagster_url}/runs/{run.run_id}",
                "tags": dict(run.tags),
            },
        )
        scope.fingerprint = sentry_fingerprint(context, failure)
        event_id = sentry_sdk.capture_message(
            sentry_message(context, failure),
            level="error",
        )

    sentry_sdk.flush(timeout=5.0)
    return event_id


# Room for the summary's prose and the step list after the run failure message,
# which is a code block and must not be cut through its closing fence.
MAX_RUN_FAILURE_MESSAGE_LENGTH = 1000


def summarize_resumes(
    failure: StepFailure | None,
    resume_attempts: int,
    step_failure_events: Sequence[Any],
    run_failure_message: str | None,
) -> str | None:
    """Explain a run reported as RunResumesExhausted or RunNotResumed.

    Returns None for any other failure, whose step failures say what broke.
    The run failure message says what ended the run: the daemon's message
    carries the dead worker's pod status, and a run failed by a resume launch
    error or the max-runtime timeout says so only there.
    """
    error_type = failure.error_type if failure is not None else None
    if error_type not in {RESUMES_EXHAUSTED, RUN_NOT_RESUMED}:
        return None
    steps = ", ".join(sorted({event.step_key for event in step_failure_events}))
    retries = (
        "If run retries launch it again, a failure of those attempts is not "
        "reported separately."
    )
    if error_type == RESUMES_EXHAUSTED:
        headline = (
            f"*Ran out of resumes* -- run monitoring resumed this run "
            f"{resume_attempts} time(s) after its worker died or was terminated "
            "(OOM, node drain, eviction or deploy), then stopped."
        )
    else:
        headline = (
            "*Interrupted and not resumed* -- this run's worker was interrupted "
            f"and run monitoring had resumed it {resume_attempts} time(s), with "
            "attempts left, but the run failed instead of resuming. The run "
            "failure below says what ended it."
        )
    message = truncate_text(
        run_failure_message or "No detail available", MAX_RUN_FAILURE_MESSAGE_LENGTH
    )
    lines = [
        f"{headline} No step failed in its own code. {retries}",
        f"*Run failure:*\n```{message}```",
    ]
    if steps:
        lines.append(f"*Interrupted step(s):* {steps}")
    # A fan-out run can interrupt hundreds of steps, and Slack rejects a
    # section over its text limit. The step list is last, so only it is cut.
    return truncate_text("\n".join(lines))


def error_message(
    context: RunFailureSensorContext,
    step_failure_events: Sequence[Any],
    *,
    resume_summary: str | None = None,
    sentry_event_id: str | None = None,
    suppressed_repeats: int = 0,
) -> list[dict[str, Any]]:
    """Format error message for Slack notification.

    Takes the step failure events rather than re-reading them: the sensor has
    already paid for that query once by the time it gets here.

    ``resume_summary`` (from ``summarize_resumes``) replaces the step failures
    of a run reported as RunResumesExhausted or RunNotResumed. They are all
    interruption tracebacks, which say nothing about why the run is down.
    """

    def format_error(error_event):
        return (
            get_exception(error_event.event_specific_data.error.to_string())
            if hasattr(error_event.event_specific_data, "error")
            and error_event.event_specific_data.error
            else "Unknown error"
        )

    error_details = [
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": (f"*Step:* {event.step_key}\n{format_error(event)}"),
            },
            "expand": False,
        }
        for event in step_failure_events[:MAX_STEP_FAILURES_PER_MESSAGE]
    ]
    omitted = len(step_failure_events) - len(error_details)
    if omitted:
        error_details.append(
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"{omitted} more failed step(s) not listed here.",
                },
            }
        )

    if resume_summary is not None:
        error_details = [
            {"type": "section", "text": {"type": "mrkdwn", "text": resume_summary}}
        ]

    # A run killed by OOM or reaped by run monitoring produces no step failure
    # events at all. Without this the message would be a bare header and job
    # name, which says nothing about what went wrong.
    if not error_details:
        failure_detail = truncate_text(
            context.failure_event.message or "No detail available",
            MAX_SLACK_ERROR_LENGTH,
        )
        error_details = [
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": (
                        "*No step failure recorded* -- the run died before or "
                        "between steps (OOM, eviction, or run monitoring "
                        "timeout).\n"
                        f"```{failure_detail}```"
                    ),
                },
            }
        ]

    blocks: list[dict[str, Any]] = [
        {
            "type": "header",
            "text": {
                "type": "plain_text",
                "text": f"Dagster {DAGSTER_ENV.capitalize()} Run Failure",
            },
        },
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": (
                    f"*Job Name:* {context.dagster_run.job_name}"
                    f"\n*Run ID:* `{context.dagster_run.run_id.split('-')[0]}`"
                ),
            },
        },
        *error_details,
    ]

    # The count is the difference between "an asset broke" and "an asset has
    # been breaking on a loop since the last message", which the unbatched
    # stream could not express except by posting thousands of times.
    if suppressed_repeats:
        blocks.append(
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": (
                        f":repeat: *{suppressed_repeats} further failures* of "
                        "this same step were suppressed since the last message."
                    ),
                },
            }
        )

    if sentry_event_id:
        blocks.append(
            {
                "type": "context",
                "elements": [
                    {"type": "mrkdwn", "text": f"Sentry event `{sentry_event_id}`"}
                ],
            }
        )

    blocks.append(
        {
            "type": "actions",
            "elements": [
                {
                    "type": "button",
                    "text": {"type": "plain_text", "text": "View in Dagster"},
                    "url": f"{dagster_url}/runs/{context.dagster_run.run_id}",
                }
            ],
        }
    )
    return blocks


# How long one distinct failure stays announced before it is announced again.
# The sensor fires per failed run with no ceiling, so a single broken asset on
# the automation treadmill posted ~27,900 messages in fourteen days -- past the
# first few, every one of them said exactly what the one before it said.
SLACK_REPEAT_WINDOW_SECONDS = 30 * 60

# Namespaced so these cannot collide with Dagster's own cursor keys in the same
# table.
SLACK_ANNOUNCEMENT_KEY_PREFIX = "ol/slack_failure_announced/"


def slack_announcement_key(fingerprint: Sequence[str]) -> str:
    """Build the rate-limit key for a failure, keyed the way Sentry groups it."""
    return SLACK_ANNOUNCEMENT_KEY_PREFIX + "|".join(fingerprint)


def repeats_to_announce(
    instance: Any,
    key: str,
    now: float,
) -> int | None:
    """Whether to post, and how many repeats were swallowed since last time.

    Returns None to stay quiet, or the number of occurrences suppressed since
    the previous message -- which is the part worth saying, because "this failed
    once" and "this failed four thousand times" are different situations and the
    unbatched stream rendered them identically.

    Deliberately does NOT open a new window; ``record_announcement`` does that,
    after Slack has accepted the message. Opening it here would mean a Vault
    outage or a Slack 5xx -- which fails the tick on purpose -- left a record
    behind saying the failure had been announced, so the retry suppressed it and
    every later occurrence stayed hidden for the rest of the window.

    Suppressions *are* recorded here, because that path posts nothing and so has
    nothing to fail.

    State lives in the run storage KV table rather than the sensor cursor:
    ``RunFailureSensorContext`` is invoked once per failed run and exposes no
    cursor to carry counts between those invocations.
    """
    record = instance.run_storage.get_cursor_values({key}).get(key)
    if not record:
        return 0

    announced_at, _, count = record.partition(":")
    last_announced, suppressed = float(announced_at), int(count)

    if now - last_announced < SLACK_REPEAT_WINDOW_SECONDS:
        instance.run_storage.set_cursor_values(
            {key: f"{last_announced}:{suppressed + 1}"}
        )
        return None

    return suppressed


def record_announcement(instance: Any, key: str, now: float) -> None:
    """Open a fresh rate-limit window, having actually announced something.

    Separate from ``repeats_to_announce`` so the window only starts once the
    message is out. Also clears the suppressed count, which the message just
    reported.
    """
    instance.run_storage.set_cursor_values({key: f"{now}:0"})


def get_slack_token() -> str:
    """Read the Slack bot token from Vault.

    Resolved per tick rather than at module import. Reading it at import meant a
    transient Vault failure silently dropped the sensor from the definitions and
    alerting vanished with nothing but a warning.
    """
    vault = authenticate_vault(DAGSTER_ENV, VAULT_ADDRESS)
    return vault.client.secrets.kv.v1.read_secret(
        path="dagster/slack", mount_point="secret-data"
    )["data"]["token"]


def announce_in_slack(
    context: RunFailureSensorContext,
    step_failure_events: Sequence[Any],
    failure: StepFailure | None,
    resume_attempts: int,
    sentry_event_id: str | None,
) -> None:
    """Post the failure to Slack unless the same one was announced recently."""
    # Sentry still receives every failure -- it aggregates, and the count is the
    # signal. Slack does not aggregate, so the same failure repeating is rate
    # limited to one message per window with a count of what it swallowed.
    #
    # The window is measured in wall-clock time rather than the run's creation
    # time: a backlog of old failures drained in one tick carries creation
    # timestamps hours apart and out of order, which would both let several
    # messages through at once and suppress newer failures behind older ones.
    run = context.dagster_run
    fingerprint = sentry_fingerprint(context, failure)
    announced_at = datetime.now(tz=UTC).timestamp()
    announcement_key = slack_announcement_key(fingerprint)
    repeats = repeats_to_announce(context.instance, announcement_key, announced_at)
    if repeats is None:
        context.log.info(
            "Suppressing Slack notification for run %s: %s was already "
            "announced within the last %d minutes.",
            run.run_id,
            "|".join(fingerprint),
            SLACK_REPEAT_WINDOW_SECONDS // 60,
        )
        return

    # Deliberately unguarded. A failure here fails the sensor tick, which
    # surfaces in the Dagster UI and in Sentry -- the alternative is alerting
    # that has quietly stopped working and nobody knowing. The window is opened
    # only after the post succeeds, so a failed post does not silence the next
    # thirty minutes.
    client = WebClient(token=get_slack_token())
    client.chat_postMessage(
        channel=slack_channel,
        blocks=error_message(
            context,
            step_failure_events,
            resume_summary=summarize_resumes(
                failure,
                resume_attempts,
                step_failure_events,
                context.failure_event.message,
            ),
            sentry_event_id=sentry_event_id,
            suppressed_repeats=repeats,
        ),
        text=f"Dagster {DAGSTER_ENV} run failure: {run.job_name}",
    )
    record_announcement(context.instance, announcement_key, announced_at)


@run_failure_sensor(
    name="run_failure_notification_sensor",
    monitor_all_code_locations=True,
    # RUNNING in production when this moved out of data_platform, by UI toggle.
    # Instigator state is keyed on (location_name, repository_name, name), so
    # the new location starts with none, and a STOPPED default would silence
    # alerting at cutover. Where it may run is decided by registration, not
    # here -- see delivery.lib.scheduled_automation.
    default_status=DefaultSensorStatus.RUNNING,
    description=(
        "Reports run failures across all code locations to Sentry and Slack. "
        "Reports one failed attempt of a run and suppresses the automatic retries "
        "after it, so a failure is announced once whether or not a retry clears "
        "it. That is the first attempt, except that one whose worker never "
        "started is skipped if it has a retry, and one whose step pods were "
        "interrupted is skipped unless it is the last retry. "
        "Slack is rate-limited per distinct failure; Sentry gets every one."
    ),
)
def run_failure_notification_sensor(context: RunFailureSensorContext) -> None:
    """Report a failed run to Sentry, then announce it in Slack.

    THROUGHPUT CEILING -- read this before trusting any timestamp this sensor
    produces. A run status sensor processes at most
    ``DAGSTER_RUN_STATUS_SENSOR_PROCESS_LIMIT`` runs per tick, which defaults to
    5, and ``monitor_all_code_locations=True`` pins the fetch limit to the same
    number (dagster ``_core/definitions/run_status_sensor_definition.py``,
    ``_get_run_status_sensor_fetch_limit``). At the default 30 second tick
    (``DEFAULT_SENSOR_DAEMON_INTERVAL``) that is 5 * 2880 = 14,400 runs per day,
    for every code location combined.

    Production failures have run at ~12,000/day, 84% of that ceiling, so the
    sensor has no room to recover from a backlog: on 2026-08-25 it was reporting
    runs that had executed on 2026-08-13, a twelve day lag. An event's timestamp
    is when this sensor reached the run, never when the run failed, and an issue
    that looks live may describe something already fixed.

    Raising the ceiling is a daemon environment change, not a code change --
    there is no argument here that moves it. Draining a large backlog also
    replays every one of those failures into Sentry and Slack, so fast-forwarding
    the cursor is usually the better answer than turning the limit up and waiting.
    """
    run = context.dagster_run

    if is_a_retried_start_timeout(context.instance, run):
        context.log.info(
            "Skipping notification for run %s: its worker never started, and "
            "run %s retries it.",
            run.run_id,
            run.tags[AUTO_RETRY_RUN_ID_TAG],
        )
        return

    if is_retry_of_a_reported_failure(context.instance, run):
        context.log.info(
            "Skipping notification for run %s: it is retry %s of a failure "
            "already reported on an earlier attempt.",
            run.run_id,
            run.tags.get(RETRY_NUMBER_TAG),
        )
        return

    # The single event-log read for this evaluation.
    # RunFailureSensorContext.get_step_failure_events queries
    # instance.get_records_for_run and caches nothing, so every helper that
    # called it for itself was another round trip on a sensor that fires once
    # per failed run across every code location.
    step_failure_events = context.get_step_failure_events()
    failure = step_failure_of(step_failure_events)

    reportable = failure_to_report(
        context.instance,
        run.run_id,
        failure,
        failed_on_steps=failed_on_its_steps(context.failure_event),
    )
    # No report is recorded for an earlier attempt, and no retry exists to
    # recover this one. If one is created later, it is suppressed.
    if reportable is None and is_the_last_retry(context.instance, run):
        reportable = (failure, 0)
    if reportable is None:
        context.log.info(
            "Skipping notification for run %s: its steps or worker were "
            "terminated (preemption, eviction, drain or deploy) and run "
            "monitoring does not resume it.",
            run.run_id,
        )
        return
    failure, resume_attempts = reportable

    sentry_event_id = capture_run_failure_to_sentry(context, failure)
    # Sentry has the failure now, so its retries stay suppressed even if Slack
    # fails. Marked last so that a failed write cannot cost the Slack message.
    try:
        announce_in_slack(
            context, step_failure_events, failure, resume_attempts, sentry_event_id
        )
    finally:
        mark_reported(context.instance, run)


def is_reported_by_the_run_failure_sensor(evaluation: Any) -> bool:
    """Whether a failed check's run already reported this with full detail.

    A failing dbt test makes ``dbt build`` exit non-zero, which fails the step
    and the run, so the run failure sensor announces it with dbt's own error
    text -- naming every failed test and the database error underneath. Repeating
    it here added a second message that named the check but not the cause, and
    described a test that errored before evaluating anything in the same words
    as a violated assertion.

    Identified by dagster-dbt's full provenance, not by ``status`` alone:
    ``status`` is caller-defined metadata that a native check is free to record
    (``{"status": "unhealthy"}``), and dropping those would silence a check
    nothing else reports. All three keys together are stamped only by
    dagster-dbt's own result-to-evaluation conversion.

    Freshness checks and native Dagster asset checks carry no such signature.
    Those have no failed run behind them, so this sensor is the only thing that
    will ever report them.
    """
    return set(evaluation.metadata or {}) >= DBT_PROVENANCE_KEYS


def is_inventory_check_outside_its_job(
    instance: Any, run_id: str, evaluation: Any, job_names: dict[str, str | None]
) -> bool:
    """Whether a failed-partition check ran as a passenger of a materialization.

    The inventory checks are meant to report once a day, from their own job.
    Dagster also runs them with every automation-requested materialization of
    the asset they watch: a check with no automation condition makes the daemon
    request the run with no check selection, and the code server expands that to
    every check on the asset. The check counts failed partitions across the
    whole asset, so a healthy partition materializing while any other is failed
    records an ERROR evaluation. Announcing those would post once per
    materialization, which is the noise the daily schedule exists to avoid.

    The evaluation is still recorded, so the Dagster UI stays current. Only the
    announcement is held for the scheduled run.

    :param instance: The Dagster instance, to look up the evaluation's run.
    :param run_id: The run that recorded the evaluation.
    :param evaluation: The asset check evaluation.
    :param job_names: Job name by run id, filled in as runs are looked up, so a
        run that evaluated several checks is read once.
    :returns: True when the evaluation should not be announced.
    :rtype: bool
    """
    if evaluation.check_name != FAILED_PARTITION_CHECK_NAME:
        return False
    if run_id not in job_names:
        run = instance.get_run_by_id(run_id)
        job_names[run_id] = run.job_name if run is not None else None
    return job_names[run_id] != FAILED_PARTITION_JOB_NAME


# Bounds on the substance appended to each failure's detail block. Kept small
# on purpose: this appends to the block's existing text rather than adding a
# block per failure, which is what keeps the 1-header-plus-1-block-per-failure
# arithmetic behind MAX_FAILURES_PER_MESSAGE intact.
MAX_METADATA_ENTRIES_PER_FAILURE = 3
MAX_METADATA_VALUE_LENGTH = 200
MAX_DESCRIPTION_LENGTH = 300

# Metadata types rendered inline. All are scalars a human can read at a
# glance -- JSON, tables and other structured metadata are left for the
# Dagster UI, which is one click away via the "View run" button, rather than
# dumped into the notification unbounded.
_RENDERABLE_METADATA_TYPES = (
    BoolMetadataValue,
    FloatMetadataValue,
    IntMetadataValue,
    MarkdownMetadataValue,
    TextMetadataValue,
    TimestampMetadataValue,
    UrlMetadataValue,
)


def _render_metadata_value(value: MetadataValue) -> str:
    if isinstance(value, TimestampMetadataValue):
        return datetime.fromtimestamp(value.value, tz=UTC).isoformat(timespec="seconds")
    return str(value.value)


def format_check_metadata(metadata: Mapping[str, Any] | None) -> str:
    """Render a bounded, human-readable subset of a check's metadata.

    Only the first MAX_METADATA_ENTRIES_PER_FAILURE scalar-valued keys render,
    in metadata's own (insertion) order -- a check author who wants something
    seen puts it first. Everything else, structured or overflow, stays in the
    UI rather than turning the notification into a dump of the mapping.
    """
    lines = []
    for key, value in (metadata or {}).items():
        if not isinstance(value, _RENDERABLE_METADATA_TYPES):
            continue
        rendered = truncate_text(
            _render_metadata_value(value), MAX_METADATA_VALUE_LENGTH
        )
        lines.append(f"• *{key}:* {rendered}")
        if len(lines) == MAX_METADATA_ENTRIES_PER_FAILURE:
            break
    return "\n".join(lines)


def asset_check_failure_message(
    failures: Sequence[tuple[str, Any]],
) -> list[dict[str, Any]]:
    """Format a batch of failed asset check evaluations for Slack.

    Each failure links to the run that produced it rather than a shared link,
    since a single batch can span multiple runs. Beneath the check name, each
    detail block also carries the check's own description (freshness checks
    write one) and a bounded slice of its metadata -- see
    format_check_metadata -- so the substance a check computed does not
    require a click into the UI to see.
    """

    def _detail_text(evaluation: Any) -> str:
        lines = [
            f"*{evaluation.asset_key.to_user_string()}* -- `{evaluation.check_name}`"
        ]
        description = getattr(evaluation, "description", None)
        if description:
            lines.append(truncate_text(description, MAX_DESCRIPTION_LENGTH))
        metadata_text = format_check_metadata(getattr(evaluation, "metadata", None))
        if metadata_text:
            lines.append(metadata_text)
        # Per-field limits (MAX_DESCRIPTION_LENGTH, MAX_METADATA_VALUE_LENGTH)
        # bound each piece, but not an unbounded metadata *key* or the sum of
        # several fields together. A section block over Slack's 3000-character
        # text limit fails the whole chat.postMessage call -- and by then the
        # sensor has already advanced its cursor past this batch, permanently
        # dropping it. This is the backstop for that.
        return truncate_text("\n".join(lines))

    detail_blocks = [
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": _detail_text(evaluation),
            },
            "accessory": {
                "type": "button",
                "text": {"type": "plain_text", "text": "View run"},
                "url": f"{dagster_url}/runs/{run_id}",
            },
        }
        for run_id, evaluation in failures
    ]
    return [
        {
            "type": "header",
            "text": {
                "type": "plain_text",
                "text": (
                    f"Dagster {DAGSTER_ENV.capitalize()} Asset Check Failure "
                    f"({len(failures)})"
                ),
            },
        },
        *detail_blocks,
    ]


def event_records_after(
    instance: Any, event_type: DagsterEventType, cursor: int | None
) -> Sequence[Any]:
    """Read the next batch of *event_type* event records above ``cursor``.

    ``ascending=True`` is load-bearing. The storage layer applies the LIMIT
    after ordering, so descending order returns the *newest* batch above the
    cursor; advancing the cursor past it would permanently skip any older
    backlog beyond CHECK_EVALUATIONS_PER_TICK. Ascending returns the oldest
    events above the cursor, so a backlog drains in order, one batch per tick,
    with no gaps and no repeats.
    """
    return instance.get_event_records(
        EventRecordsFilter(event_type=event_type, after_cursor=cursor),
        limit=CHECK_EVALUATIONS_PER_TICK,
        ascending=True,
    )


def check_evaluation_records(instance: Any, cursor: int | None) -> Sequence[Any]:
    """Read the next batch of asset check evaluation event records above ``cursor``."""
    return event_records_after(
        instance, DagsterEventType.ASSET_CHECK_EVALUATION, cursor
    )


def collect_new_check_failures(
    instance: Any, cursor: int | None
) -> tuple[list[tuple[str, Any]], str | None]:
    """Read the next batch of asset check evaluations above ``cursor``.

    Returns (run_id, evaluation) pairs for the ERROR-severity failures in that
    batch and the cursor to store, or an empty list and None when there is
    nothing new. The run_id travels with each evaluation because
    ``AssetCheckEvaluation`` itself carries none -- it is only on the
    surrounding event log record -- and the Slack message needs it to link
    back to the run that raised the failure.

    At most MAX_FAILURES_PER_MESSAGE failures are returned, so a tick posts one
    Slack message. The cursor then stops at the last of them and the rest of
    the batch is read again next tick. Splitting a tick's failures over several
    messages would not be safe: a failed post fails the tick, the cursor is not
    saved, and the next tick would repost the messages that did go out.
    """
    records = check_evaluation_records(instance, cursor)
    if not records:
        return [], None

    # WARN-severity checks are advisory; only ERROR is worth a notification. dbt
    # tests are dropped because their run failure already reports them in full,
    # and the failed-partition inventory is announced only from its own job.
    job_names: dict[str, str | None] = {}

    def select(record: Any) -> tuple[str, Any] | None:
        run_id = record.event_log_entry.run_id
        evaluation = record.event_log_entry.dagster_event.event_specific_data
        if (
            not evaluation.passed
            and evaluation.severity == AssetCheckSeverity.ERROR
            and not is_reported_by_the_run_failure_sensor(evaluation)
            and not is_inventory_check_outside_its_job(
                instance, run_id, evaluation, job_names
            )
        ):
            return run_id, evaluation
        return None

    return _one_message_of(records, select)


def _one_message_of[T](
    records: Sequence[Any], select: Callable[[Any], T | None]
) -> tuple[list[T], str]:
    """Select from an ascending batch of *records*, one Slack message's worth.

    Returns what *select* kept (it returns None for a record to skip) and the
    cursor to store. Once MAX_FAILURES_PER_MESSAGE are kept, the cursor stops at
    the last of them, so the rest of the batch is read again next tick;
    otherwise it is the batch's newest record, so nothing older is left behind
    and nothing newer is re-delivered.
    """
    selected: list[T] = []
    for record in records:
        item = select(record)
        if item is not None:
            selected.append(item)
            if len(selected) == MAX_FAILURES_PER_MESSAGE:
                return selected, str(record.storage_id)
    return selected, str(records[-1].storage_id)


def latest_check_evaluation_cursor(instance: Any) -> str:
    """Where a sensor with no cursor yet should start: after everything so far.

    A missing cursor means ``after_cursor=None``, which reads from the start of
    the event log. That drained the whole history of check evaluations into
    Slack, one batch per tick, whenever the sensor's state started empty --
    which is what happens every time it moves to a new code location, because
    instigator state is keyed on the location name. The run failure sensor
    does not have this problem: Dagster initializes a run status sensor's
    cursor to the latest event on its first tick (``run_status_sensor_definition``
    in dagster 1.13) and this does the same.

    Returns "-1" when there are no evaluations at all, so the first one ever
    recorded is still reported.
    """
    return latest_event_cursor(instance, DagsterEventType.ASSET_CHECK_EVALUATION)


def latest_event_cursor(
    instance: Any, event_type: DagsterEventType, before_timestamp: float | None = None
) -> str:
    """Return the storage id of the newest *event_type* record, or "-1" if none.

    See latest_check_evaluation_cursor for why a sensor starts here.

    :param before_timestamp: only consider records older than this epoch time,
        so a first tick still reads the records written since.
    """
    records = instance.get_event_records(
        EventRecordsFilter(event_type=event_type, before_timestamp=before_timestamp),
        limit=1,
        ascending=False,
    )
    return str(records[0].storage_id) if records else "-1"


def first_freshness_cursor(instance: Any) -> str:
    """Where a freshness state change sensor with no cursor yet should start.

    FRESHNESS_FIRST_TICK_LOOKBACK_SECONDS back, not at the newest change. The
    daemon writes a model's first state as soon as the code location giving it a
    policy loads, and never repeats a state, so a change written before the
    sensor's first tick (e.g. lakehouse deployed ahead of delivery) would
    otherwise never be read. The cost is reading up to a day of changes again
    once when the sensor's state starts empty.
    """
    return latest_event_cursor(
        instance,
        DagsterEventType.FRESHNESS_STATE_CHANGE,
        before_timestamp=time.time() - FRESHNESS_FIRST_TICK_LOOKBACK_SECONDS,
    )


@sensor(
    name="asset_check_failure_sensor",
    minimum_interval_seconds=300,
    # RUNNING in production when this moved out of data_platform; see the run
    # failure sensor above.
    default_status=DefaultSensorStatus.RUNNING,
    description=(
        "Announces ERROR-severity failures of checks that have no failed run "
        "behind them -- any native Dagster asset check, e.g. the Google Ads "
        "last-update freshness checks "
        "-- in Slack. A failing dbt test does fail its run, so it is left to the "
        "run failure sensor, which reports it with dbt's own error text."
    ),
)
def asset_check_failure_sensor(context: SensorEvaluationContext) -> None:
    """Post newly-failed ERROR-severity asset checks to Slack."""
    if not context.cursor:
        context.update_cursor(latest_check_evaluation_cursor(context.instance))
        return

    cursor = int(context.cursor)

    failures, next_cursor = collect_new_check_failures(context.instance, cursor)
    if next_cursor is None:
        return

    context.update_cursor(next_cursor)

    if not failures:
        return

    client = WebClient(token=get_slack_token())
    client.chat_postMessage(
        channel=slack_channel,
        blocks=asset_check_failure_message(failures),
        text=(
            f"Dagster {DAGSTER_ENV}: {len(failures)} asset check "
            f"failure{'s' if len(failures) > 1 else ''}"
        ),
    )


def collect_new_freshness_failures(
    instance: Any, cursor: int | None
) -> tuple[list[Any], str | None]:
    """Read the next batch of freshness state changes above ``cursor``.

    Returns the records of the changes to FAIL in that batch and the cursor to
    store, or an empty list and None when there is nothing new. The freshness
    daemon records a change only when an asset's state differs from its last
    one, so an asset that stays stale is reported once, not on every
    evaluation. Capped at MAX_FAILURES_PER_MESSAGE as collect_new_check_failures
    is, for the same reason. A FAIL that only returns from a policy reload (see
    is_back_from_a_policy_gap) is skipped.
    """
    records = event_records_after(
        instance, DagsterEventType.FRESHNESS_STATE_CHANGE, cursor
    )
    if not records:
        return [], None
    # A FAIL that a later change in the same batch recovered is not news. Matters
    # most on a first tick, which re-reads a day of changes. A later change to
    # NOT_APPLICABLE is not a recovery: the FAIL is announced, and the return
    # from the policy gap is the one skipped.
    last_recovery = {
        change.key: record.storage_id
        for record in records
        if (
            change := record.event_log_entry.dagster_event.event_specific_data
        ).new_state
        not in {FRESHNESS_FAIL_STATE, FRESHNESS_NOT_APPLICABLE_STATE}
    }
    return _one_message_of(
        records,
        lambda record: (
            record
            if (
                change := record.event_log_entry.dagster_event.event_specific_data
            ).new_state
            == FRESHNESS_FAIL_STATE
            and last_recovery.get(change.key, -1) < record.storage_id
            and not is_back_from_a_policy_gap(instance, record)
            else None
        ),
    )


def is_back_from_a_policy_gap(instance: Any, record: Any) -> bool:
    """Whether this change to FAIL only ends a gap in the asset's policy.

    While the code location that gives an asset its policy reloads, the asset's
    only definition is another location's reference to it, which has none. The
    daemon records FAIL -> NOT_APPLICABLE and then, once the location is back,
    NOT_APPLICABLE -> FAIL; in production dimensional/dim_concept, which the ml
    location reads, did this on every lakehouse reload. The FAIL before the gap
    was announced by this tick or an earlier one, since a later change to
    NOT_APPLICABLE does not supersede it (see collect_new_freshness_failures). A
    policy that is new and failing has no FAIL before its NOT_APPLICABLE, so it
    is still announced.
    """
    change = record.event_log_entry.dagster_event.event_specific_data
    if change.previous_state != FRESHNESS_NOT_APPLICABLE_STATE:
        return False
    before = instance.get_event_records(
        EventRecordsFilter(
            event_type=DagsterEventType.FRESHNESS_STATE_CHANGE,
            asset_key=change.key,
            before_cursor=record.storage_id,
        ),
        limit=1,
        ascending=False,
    )
    return bool(before) and (
        before[0].event_log_entry.dagster_event.event_specific_data.previous_state
        == FRESHNESS_FAIL_STATE
    )


def freshness_failure_message(
    failures: Sequence[tuple[Any, float | None]],
) -> list[dict[str, Any]]:
    """Format a batch of freshness state changes to FAIL for Slack.

    :param failures: each change with its asset's last materialization time
        (epoch seconds), or None when the asset has never materialized.
    """

    def _detail_text(change: Any, last_materialized: float | None) -> str:
        updated = (
            datetime.fromtimestamp(last_materialized, UTC).strftime(
                "%Y-%m-%d %H:%M UTC"
            )
            if last_materialized is not None
            else "never"
        )
        return truncate_text(
            f"*{change.key.to_user_string()}* -- freshness policy FAIL "
            f"(was {change.previous_state.value})\nLast materialized: {updated}"
        )

    detail_blocks = [
        {
            "type": "section",
            "text": {"type": "mrkdwn", "text": _detail_text(change, last)},
            "accessory": {
                "type": "button",
                "text": {"type": "plain_text", "text": "View asset"},
                "url": f"{dagster_url}/assets/"
                + "/".join(quote(part, safe="") for part in change.key.path),
            },
        }
        for change, last in failures
    ]
    return [
        {
            "type": "header",
            "text": {
                "type": "plain_text",
                "text": (
                    f"Dagster {DAGSTER_ENV.capitalize()} Freshness Failure "
                    f"({len(failures)})"
                ),
            },
        },
        *detail_blocks,
    ]


@sensor(
    name="freshness_failure_sensor",
    minimum_interval_seconds=300,
    default_status=DefaultSensorStatus.RUNNING,
    description=(
        "Announces each asset whose freshness policy turns FAIL in Slack. The "
        "freshness daemon evaluates the policies and records the state "
        "changes; no run or asset check is involved, so neither of the other "
        "failure sensors sees them."
    ),
)
def freshness_failure_sensor(context: SensorEvaluationContext) -> None:
    """Post assets that newly failed their freshness policy to Slack."""
    if not context.cursor:
        context.update_cursor(first_freshness_cursor(context.instance))
        return

    records, next_cursor = collect_new_freshness_failures(
        context.instance, int(context.cursor)
    )
    if next_cursor is None:
        return

    context.update_cursor(next_cursor)

    if not records:
        return

    failures = []
    for record in records:
        change = record.event_log_entry.dagster_event.event_specific_data
        latest = context.instance.get_latest_materialization_event(change.key)
        failures.append((change, latest.timestamp if latest else None))
    client = WebClient(token=get_slack_token())
    client.chat_postMessage(
        channel=slack_channel,
        blocks=freshness_failure_message(failures),
        text=(
            f"Dagster {DAGSTER_ENV}: {len(failures)} asset"
            f"{'s' if len(failures) > 1 else ''} failed freshness"
        ),
    )


FAILURE_NOTIFICATION_SENSORS = (
    run_failure_notification_sensor,
    asset_check_failure_sensor,
    freshness_failure_sensor,
)
