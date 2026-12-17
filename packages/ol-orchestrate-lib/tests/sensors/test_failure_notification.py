"""Unit tests for the deployment-wide failure notification sensors."""

from __future__ import annotations

import dataclasses
from types import SimpleNamespace
from typing import Any

import pytest
import sentry_sdk
from dagster import (
    AssetCheckSeverity,
    AssetKey,
    DagsterEventType,
    DagsterInstance,
    MetadataValue,
    RetryPolicy,
    build_run_status_sensor_context,
)
from dagster._core.events import DagsterEvent, JobFailureData, RunFailureReason
from dagster._core.storage.tags import (
    AUTO_RETRY_RUN_ID_TAG as DAGSTER_AUTO_RETRY_RUN_ID_TAG,
)
from dagster._core.test_utils import create_run_for_test, instance_for_test
from ol_orchestrate.lib.constants import DAGSTER_ENV
from ol_orchestrate.lib.failed_partitions import (
    FAILED_PARTITION_CHECK_NAME,
    FAILED_PARTITION_JOB_NAME,
)
from ol_orchestrate.lib.sentry import PARTITION_NAME_TAG
from ol_orchestrate.sensors import failure_notification
from ol_orchestrate.sensors.failure_notification import (
    AUTO_RETRY_RUN_ID_TAG,
    CHECK_EVALUATIONS_PER_TICK,
    FAILURE_NOTIFICATION_SENSORS,
    MAX_FAILURES_PER_MESSAGE,
    MAX_METADATA_ENTRIES_PER_FAILURE,
    MAX_SENTRY_ERROR_LENGTH,
    MAX_SLACK_TEXT_LENGTH,
    RESUMES_EXHAUSTED,
    RETRY_NUMBER_TAG,
    RUN_NOT_RESUMED,
    as_resumes_exhausted,
    asset_check_failure_message,
    asset_check_failure_sensor,
    capture_run_failure_to_sentry,
    collect_new_check_failures,
    collect_new_freshness_failures,
    dagster_url,
    error_message,
    failed_on_its_steps,
    failure_to_report,
    first_freshness_cursor,
    format_check_metadata,
    freshness_failure_message,
    freshness_failure_sensor,
    get_exception,
    is_a_retried_start_timeout,
    is_an_interrupted_worker,
    is_reported_by_the_run_failure_sensor,
    is_retry_of_a_reported_failure,
    latest_check_evaluation_cursor,
    latest_event_cursor,
    mark_reported,
    record_announcement,
    repeats_to_announce,
    run_failure_notification_sensor,
    sentry_failure_detail,
    sentry_fingerprint,
    sentry_message,
    step_failure_of,
    summarize_resumes,
    truncate_text,
)
from sentry_sdk.transport import Transport

ERROR = AssetCheckSeverity.ERROR
WARN = AssetCheckSeverity.WARN
CODE_LOCATION = "edxorg"

# ── Helpers ───────────────────────────────────────────────────────────────────


class RecordingTransport(Transport):
    """Stands in for the Sentry HTTP transport and keeps every event."""

    def __init__(self) -> None:
        super().__init__()
        self.envelopes: list[Any] = []

    def capture_envelope(self, envelope: Any) -> None:
        self.envelopes.append(envelope)

    def events(self) -> list[dict[str, Any]]:
        return [
            item.payload.json
            for envelope in self.envelopes
            for item in envelope.items
            if item.headers.get("type") == "event"
        ]


@pytest.fixture
def recorded_events() -> RecordingTransport:
    """Initialize Sentry against a recording transport for one test.

    capture_run_failure_to_sentry no-ops unless a client is active, so the
    tests that assert on its output have to give it one.
    """
    transport = RecordingTransport()
    sentry_sdk.init(dsn="https://key@example.ingest.sentry.io/1", transport=transport)
    return transport


def _origin(location_name: str | None) -> Any:
    """Build the nesting the sensor reads a run's code location out of."""
    if location_name is None:
        return None
    return SimpleNamespace(
        repository_origin=SimpleNamespace(
            code_location_origin=SimpleNamespace(location_name=location_name)
        )
    )


def _run(location: str | None = CODE_LOCATION, **tags: str) -> Any:
    return SimpleNamespace(
        tags=tags,
        run_id="0123abcd-4567-89ef-0123-456789abcdef",
        job_name="a_job",
        remote_job_origin=_origin(location),
    )


def _partition_of(run: Any) -> str:
    """Return what capture_run_failure_to_sentry tags as dagster_partition."""
    return run.tags.get(PARTITION_NAME_TAG, "none")


def _context(
    step_failure_events: list[Any],
    failure_message: str = "",
    location: str | None = CODE_LOCATION,
) -> Any:
    return SimpleNamespace(
        dagster_run=_run(location=location),
        get_step_failure_events=lambda: step_failure_events,
        failure_event=SimpleNamespace(message=failure_message),
    )


def _step_failure(
    step_key: str,
    error_text: str,
    cls_name: str = "ValueError",
    cause: Any = None,
) -> Any:
    return SimpleNamespace(
        step_key=step_key,
        event_specific_data=SimpleNamespace(
            error=SimpleNamespace(
                to_string=lambda: error_text, cls_name=cls_name, cause=cause
            )
        ),
    )


def _failure_of(context: Any) -> Any:
    """Build the snapshot the sensor threads through its reporting helpers.

    The production sensor reads the step failure events once per evaluation and
    passes the reduction around; these tests do the same rather than letting
    each helper read for itself, which is the behaviour under test.
    """
    return step_failure_of(context.get_step_failure_events())


def _block_text(blocks: list[dict[str, Any]]) -> str:
    return "\n".join(
        block.get("text", {}).get("text", "")
        for block in blocks
        if isinstance(block.get("text"), dict)
    )


# ── Retry suppression ─────────────────────────────────────────────────────────

# What fails an attempt of a run in these tests.
REAL = "a step failed"
EVICTED = "its step pods were interrupted"
TIMED_OUT = "its worker never started"


@pytest.fixture
def reported_runs(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Collect the run ids the sensor sends to Sentry, and swallow Slack posts."""
    reported: list[str] = []
    monkeypatch.setattr(
        failure_notification,
        "capture_run_failure_to_sentry",
        lambda context, _failure: reported.append(context.dagster_run.run_id),
    )
    monkeypatch.setattr(failure_notification, "get_slack_token", lambda: "token")
    monkeypatch.setattr(
        failure_notification,
        "WebClient",
        lambda **_: SimpleNamespace(chat_postMessage=lambda **_: None),
    )
    return reported


def _fail(instance: DagsterInstance, run_id: str, cause: str) -> None:
    """Fail a run the way Dagster does for this cause."""
    run = instance.get_run_by_id(run_id)
    assert run is not None
    reason = (
        RunFailureReason.START_TIMEOUT
        if cause == TIMED_OUT
        else RunFailureReason.STEP_FAILURE
    )
    instance.report_run_failed(
        run, cause, JobFailureData(error=None, failure_reason=reason)
    )


def _tick(
    instance: DagsterInstance,
    monkeypatch: pytest.MonkeyPatch,
    run_id: str,
    cause: str,
) -> None:
    """Evaluate the sensor for a failed run, read back as the daemon reads it."""
    run = instance.get_run_by_id(run_id)
    assert run is not None
    event = DagsterEvent(
        event_type_value=DagsterEventType.RUN_FAILURE.value,
        job_name=run.job_name,
        message=cause,
        event_specific_data=JobFailureData(
            error=None,
            failure_reason=RunFailureReason(run.tags["dagster/failure_reason"]),
        ),
    )
    context = build_run_status_sensor_context(
        sensor_name="run_failure_notification_sensor",
        dagster_event=event,
        dagster_instance=instance,
        dagster_run=run,
    ).for_run_failure()
    cls_name = {REAL: "ValueError", EVICTED: "DagsterExecutionInterruptedError"}
    steps = (
        []
        if cause == TIMED_OUT
        else [_step_failure("a_step", cause, cls_name=cls_name[cause])]
    )
    monkeypatch.setattr(type(context), "get_step_failure_events", lambda _self: steps)
    run_failure_notification_sensor(context)


def _retry(instance: DagsterInstance, run_id: str, number: int) -> str:
    """Create a run's automatic retry and link the two as the daemon does."""
    parent = instance.get_run_by_id(run_id)
    assert parent is not None
    inherited = {k: v for k, v in parent.tags.items() if not k.startswith("dagster/")}
    retry = create_run_for_test(
        instance,
        job_name=parent.job_name,
        parent_run_id=run_id,
        root_run_id=parent.root_run_id or run_id,
        tags={**inherited, RETRY_NUMBER_TAG: str(number)},
    )
    instance.add_run_tags(run_id, {AUTO_RETRY_RUN_ID_TAG: retry.run_id})
    return retry.run_id


@pytest.mark.parametrize(
    ("attempts", "reported_attempts"),
    [
        ([REAL, REAL, REAL, REAL], [0]),
        ([TIMED_OUT, REAL, REAL], [1]),
        ([TIMED_OUT, TIMED_OUT, TIMED_OUT, TIMED_OUT], [3]),
        ([TIMED_OUT, EVICTED, REAL, REAL], [2]),
        ([EVICTED, REAL, REAL], [1]),
        ([REAL, TIMED_OUT, REAL], [0]),
        ([REAL, EVICTED, TIMED_OUT], [0]),
        ([TIMED_OUT], [0]),
        ([TIMED_OUT, EVICTED], [1]),
        ([TIMED_OUT, EVICTED, EVICTED, EVICTED], [3]),
        ([EVICTED, EVICTED], [1]),
        ([REAL, EVICTED], [0]),
    ],
    ids=lambda value: " > ".join(map(str, value)),
)
def test_a_run_whose_attempts_all_fail_is_reported_once(
    attempts: list[str],
    reported_attempts: list[int],
    reported_runs: list[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The last attempt listed has no retry after it.

    Each retry is created before the sensor reads its parent, as happened for
    every start timeout in production from 2026-12-10 to 12-17.
    """
    with instance_for_test() as instance:
        run_ids = [create_run_for_test(instance).run_id]
        for number, cause in enumerate(attempts, start=1):
            run_id = run_ids[-1]
            _fail(instance, run_id, cause)
            if number < len(attempts):
                run_ids.append(_retry(instance, run_id, number))
            _tick(instance, monkeypatch, run_id, cause)

    assert reported_runs == [run_ids[n] for n in reported_attempts]


def test_a_start_timeout_read_before_its_retry_exists_is_reported_once(
    reported_runs: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Covers a retry that is created later and one that never is."""
    with instance_for_test() as instance:
        run_id = create_run_for_test(instance).run_id
        _fail(instance, run_id, TIMED_OUT)
        _tick(instance, monkeypatch, run_id, TIMED_OUT)
        retry_id = _retry(instance, run_id, 1)
        _fail(instance, retry_id, REAL)
        _tick(instance, monkeypatch, retry_id, REAL)

    assert reported_runs == [run_id]


def test_an_interrupted_first_attempt_with_no_retry_is_still_skipped(
    reported_runs: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    with instance_for_test() as instance:
        run_id = create_run_for_test(instance).run_id
        _fail(instance, run_id, EVICTED)
        _tick(instance, monkeypatch, run_id, EVICTED)

    assert reported_runs == []


@pytest.mark.parametrize(
    ("parent_reported", "expected"), [(True, True), (False, False)]
)
def test_a_retry_whose_parent_was_deleted(
    *, parent_reported: bool, expected: bool
) -> None:
    """The record of a report outlives the run it is about."""
    with instance_for_test() as instance:
        parent = create_run_for_test(instance)
        retry = instance.get_run_by_id(_retry(instance, parent.run_id, 1))
        assert retry is not None
        if parent_reported:
            mark_reported(instance, parent)
        instance.delete_run(parent.run_id)

        assert is_retry_of_a_reported_failure(instance, retry) is expected


def test_a_start_timeout_whose_retry_was_deleted_is_reported(
    reported_runs: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    with instance_for_test() as instance:
        run_id = create_run_for_test(instance).run_id
        _fail(instance, run_id, TIMED_OUT)
        instance.delete_run(_retry(instance, run_id, 1))
        _tick(instance, monkeypatch, run_id, TIMED_OUT)

    assert reported_runs == [run_id]


def test_an_interrupted_retry_whose_own_retry_was_deleted_is_reported(
    reported_runs: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    with instance_for_test() as instance:
        run_id = create_run_for_test(instance).run_id
        _fail(instance, run_id, EVICTED)
        retry_id = _retry(instance, run_id, 1)
        _tick(instance, monkeypatch, run_id, EVICTED)
        _fail(instance, retry_id, EVICTED)
        instance.delete_run(_retry(instance, retry_id, 2))
        _tick(instance, monkeypatch, retry_id, EVICTED)

    assert reported_runs == [retry_id]


def test_reporting_a_run_leaves_its_tags_alone(
    reported_runs: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Dagster writes a run's tags back whole, so a write here could drop the
    retry daemon's tag and leave the run waiting for a retry forever.
    """
    with instance_for_test() as instance:
        run_id = create_run_for_test(instance).run_id
        _fail(instance, run_id, REAL)
        before = instance.get_run_by_id(run_id)
        _tick(instance, monkeypatch, run_id, REAL)
        after = instance.get_run_by_id(run_id)

    assert reported_runs == [run_id]
    assert before is not None
    assert after is not None
    assert after.tags == before.tags


def test_a_failed_slack_post_still_suppresses_the_retries(
    reported_runs: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(**_: Any) -> None:
        msg = "slack is down"
        raise RuntimeError(msg)

    monkeypatch.setattr(
        failure_notification,
        "WebClient",
        lambda **_: SimpleNamespace(chat_postMessage=refuse),
    )
    with instance_for_test() as instance:
        run_id = create_run_for_test(instance).run_id
        _fail(instance, run_id, REAL)
        retry_id = _retry(instance, run_id, 1)
        with pytest.raises(RuntimeError, match="slack is down"):
            _tick(instance, monkeypatch, run_id, REAL)
        _fail(instance, retry_id, REAL)
        _tick(instance, monkeypatch, retry_id, REAL)

    assert reported_runs == [run_id]


@pytest.mark.usefixtures("reported_runs")
def test_a_failed_marker_write_does_not_cost_the_slack_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    posts: list[dict[str, Any]] = []
    monkeypatch.setattr(
        failure_notification,
        "WebClient",
        lambda **_: SimpleNamespace(chat_postMessage=lambda **post: posts.append(post)),
    )

    def fail_to_write(*_: Any) -> None:
        msg = "database is gone"
        raise RuntimeError(msg)

    monkeypatch.setattr(failure_notification, "mark_reported", fail_to_write)
    with instance_for_test() as instance:
        run_id = create_run_for_test(instance).run_id
        _fail(instance, run_id, REAL)
        with pytest.raises(RuntimeError, match="database is gone"):
            _tick(instance, monkeypatch, run_id, REAL)

    assert len(posts) == 1


def test_dagster_tags_a_start_timeout_the_way_the_sensor_reads_it() -> None:
    """The retry tag is compared with Dagster's constant, the reason with a run."""
    with instance_for_test() as instance:
        run_id = create_run_for_test(instance).run_id
        _fail(instance, run_id, TIMED_OUT)
        timed_out = instance.get_run_by_id(run_id)
        assert timed_out is not None
        assert not is_a_retried_start_timeout(instance, timed_out)

        retry_id = create_run_for_test(instance).run_id
        instance.add_run_tags(run_id, {DAGSTER_AUTO_RETRY_RUN_ID_TAG: retry_id})
        retried = instance.get_run_by_id(run_id)
        assert retried is not None
        assert is_a_retried_start_timeout(instance, retried)


# ── Message formatting ────────────────────────────────────────────────────────


def test_error_message_falls_back_when_no_step_failures() -> None:
    """OOM kills and run-monitoring reaps produce no step failure events."""
    context = _context([], failure_message="Run worker terminated unexpectedly")

    blocks = error_message(context, context.get_step_failure_events())

    text = _block_text(blocks)
    assert "No step failure recorded" in text
    assert "Run worker terminated unexpectedly" in text


def test_error_message_includes_step_detail_when_present() -> None:
    context = _context([_step_failure("some_model", "boom")])

    text = _block_text(error_message(context, context.get_step_failure_events()))

    assert "some_model" in text
    assert "boom" in text


def test_error_message_includes_sentry_event_id_when_given() -> None:
    context = _context([_step_failure("some_model", "boom")])

    blocks = error_message(
        context, context.get_step_failure_events(), sentry_event_id="cafebabe"
    )

    context_blocks = [b for b in blocks if b["type"] == "context"]
    assert "cafebabe" in context_blocks[0]["elements"][0]["text"]


def test_error_message_omits_sentry_block_when_sentry_disabled() -> None:
    context = _context([_step_failure("some_model", "boom")])

    blocks = error_message(
        context, context.get_step_failure_events(), sentry_event_id=None
    )

    assert not [b for b in blocks if b["type"] == "context"]


@pytest.mark.parametrize(("failed", "omitted"), [(44, 0), (45, 1), (200, 156)])
def test_error_message_stays_within_slacks_block_limit(
    failed: int, omitted: int
) -> None:
    """Slack rejects a message over 50 blocks, which loses the alert."""
    steps = [_step_failure(f"step_{n}", "boom") for n in range(failed)]

    blocks = error_message(
        _context(steps), steps, sentry_event_id="cafebabe", suppressed_repeats=3
    )

    assert len(blocks) <= 50
    text = _block_text(blocks)
    assert "step_43" in text
    assert (f"{omitted} more" in text) is (omitted > 0)
    assert blocks[-1]["type"] == "actions"


def test_error_message_always_links_back_to_the_run() -> None:
    blocks = error_message(_context([]), [])

    actions = [b for b in blocks if b["type"] == "actions"]
    assert actions, "message carries no link back to Dagster"
    assert "/runs/" in actions[0]["elements"][0]["url"]


# ── Sentry fingerprinting ─────────────────────────────────────────────────────


def test_sensor_fingerprint_matches_the_in_process_hook() -> None:
    """The two reporting paths must group into one Sentry issue, not two.

    Both build it through ol_orchestrate.lib.sentry.failure_fingerprint; a
    mismatch here raises a duplicate issue for every single failure.
    """
    context = _context([_step_failure("some_model", "boom", cls_name="ValueError")])

    assert sentry_fingerprint(context, _failure_of(context)) == [
        DAGSTER_ENV,
        CODE_LOCATION,
        "some_model",
        "ValueError",
    ]


def test_sensor_fingerprint_does_not_group_on_the_launch_path() -> None:
    """DAGSTER-2C and DAGSTER-29 were one OVS failure wearing two issue numbers.

    The triple used to lead with ``job_name``, so the same defect split in two
    when one run came from the automation sensor's ``__ASSET_JOB`` and the other
    from ``ovs_videos_webhook_job``. How a run was launched is not a property of
    what broke.
    """
    context = _context([_step_failure("ovs_videos", "boom")])

    assert context.dagster_run.job_name not in sentry_fingerprint(
        context, _failure_of(context)
    )


def test_sensor_fingerprint_names_the_location_that_broke() -> None:
    """The location tag was hardcoded to this sensor's own code location."""
    context = _context([_step_failure("some_model", "boom")], location="lakehouse")

    assert sentry_fingerprint(context, _failure_of(context))[1] == "lakehouse"


def test_the_sensor_tags_the_partition_like_the_hook_does(
    recorded_events: RecordingTransport,
) -> None:
    """Both paths read the same run tag, so a partitioned failure is findable
    whichever one reported it.

    Asserts on the event capture_run_failure_to_sentry actually emitted. An
    earlier version of this test called a local helper that re-implemented the
    production tag lookup, so it would have passed with the tag removed
    entirely.
    """
    context = _context([_step_failure("some_model", "boom")])
    context.dagster_run.tags[PARTITION_NAME_TAG] = "course-v1:MITx+6.002x+2T2024"

    capture_run_failure_to_sentry(context, _failure_of(context))

    (event,) = recorded_events.events()
    assert event["tags"]["dagster_partition"] == "course-v1:MITx+6.002x+2T2024"


def test_an_unpartitioned_run_is_tagged_none(
    recorded_events: RecordingTransport,
) -> None:
    """Matches the hook's fallback, so the two are one Sentry search."""
    context = _context([_step_failure("some_model", "boom")])
    capture_run_failure_to_sentry(context, _failure_of(context))

    (event,) = recorded_events.events()
    assert event["tags"]["dagster_partition"] == "none"


def test_sensor_fingerprint_tolerates_a_run_with_no_origin() -> None:
    """A run submitted without a remote origin still has to group somewhere."""
    context = _context([_step_failure("some_model", "boom")], location=None)

    assert sentry_fingerprint(context, _failure_of(context))[1] == "unknown"


def test_sensor_fingerprint_groups_process_deaths_separately() -> None:
    """No step failure means the hook never ran, so there is nothing to match."""
    context = _context([])

    assert sentry_fingerprint(context, _failure_of(context)) == [
        DAGSTER_ENV,
        CODE_LOCATION,
        "run",
        "run_failure",
    ]


def test_sensor_fingerprint_survives_a_missing_error_payload() -> None:
    failure = SimpleNamespace(
        step_key="some_model", event_specific_data=SimpleNamespace()
    )
    context = _context([failure])

    assert sentry_fingerprint(context, _failure_of(context)) == [
        DAGSTER_ENV,
        CODE_LOCATION,
        "some_model",
        "run_failure",
    ]


def test_sensor_fingerprint_unwraps_dagsters_user_code_wrapper() -> None:
    """The serialized error is Dagster's wrapper, not what user code raised.

    A step raising FileNotFoundError serializes with
    ``cls_name="DagsterExecutionStepExecutionError"`` and the real exception one
    level down in ``cause``. Fingerprinting the wrapper never matched the hook's
    ``type(exception).__name__``, so every step failure raised two Sentry issues
    instead of one -- DAGSTER-3 from the hook and DAGSTER-5 from this sensor,
    for the identical failures.
    """
    context = _context(
        [
            _step_failure(
                "extract_edxorg_courserun_metadata",
                "boom",
                cls_name="DagsterExecutionStepExecutionError",
                cause=SimpleNamespace(cls_name="FileNotFoundError", cause=None),
            )
        ]
    )

    assert sentry_fingerprint(context, _failure_of(context)) == [
        DAGSTER_ENV,
        CODE_LOCATION,
        "extract_edxorg_courserun_metadata",
        "FileNotFoundError",
    ]


def test_sensor_fingerprint_unwraps_only_the_dagster_layer() -> None:
    """Unwrapping stops at the first non-Dagster class.

    The hook captures the exception user code raised, not whatever that was
    chained from, so descending the whole cause chain would miss it in the
    other direction.
    """
    context = _context(
        [
            _step_failure(
                "some_model",
                "boom",
                cls_name="DagsterExecutionLoadInputError",
                cause=SimpleNamespace(
                    cls_name="FileNotFoundError",
                    cause=SimpleNamespace(cls_name="NoSuchKey", cause=None),
                ),
            )
        ]
    )

    assert sentry_fingerprint(context, _failure_of(context))[3] == "FileNotFoundError"


def test_sensor_fingerprint_keeps_a_wrapper_with_no_cause() -> None:
    """A wrapper that serialized without a cause still names something."""
    context = _context(
        [
            _step_failure(
                "some_model", "boom", cls_name="DagsterExecutionStepExecutionError"
            )
        ]
    )

    assert (
        sentry_fingerprint(context, _failure_of(context))[3]
        == "DagsterExecutionStepExecutionError"
    )


@pytest.mark.parametrize(
    "retry_policy", [None, RetryPolicy(max_retries=1)], ids=["plain", "retried"]
)
def test_sensor_fingerprint_matches_a_real_dagster_step_failure(
    retry_policy: RetryPolicy | None,
) -> None:
    """End-to-end: the sensor and the hook must agree on a real failure.

    The hand-built fixtures above are only as good as our model of Dagster's
    serialization -- and the original bug survived precisely because the old
    fixture set cls_name to the user exception directly, which is not what
    Dagster produces. This executes a real job and compares the sensor's
    fingerprint against what the *actual* hook records, rather than against a
    hardcoded string, so neither side can drift without failing here.

    The ``retried`` case covers an op whose RetryPolicy is exhausted, which
    Dagster serializes as ``RetryRequestedFromPolicy -> <user exception>``.
    Several delivery assets carry a RetryPolicy, so that wrapper is
    on a live path.
    """
    from dagster import (  # noqa: PLC0415
        DagsterEventType,
        HookContext,
        failure_hook,
        job,
        op,
    )

    hook_recorded: dict[str, str] = {}

    @failure_hook(name="record")
    def record(context: HookContext) -> None:
        # Mirrors ol_orchestrate.lib.sentry.capture_exception_to_sentry.
        hook_recorded[context.step_key] = type(context.op_exception).__name__

    @op(retry_policy=retry_policy)
    def raises_file_not_found():
        msg = "The specified key does not exist."
        raise FileNotFoundError(msg)

    @job(hooks={record})
    def a_job():
        raises_file_not_found()

    result = a_job.execute_in_process(raise_on_error=False)
    step_failures = [
        event
        for event in result.all_events
        if event.event_type == DagsterEventType.STEP_FAILURE
    ]
    fingerprint = sentry_fingerprint(
        _context(step_failures), step_failure_of(step_failures)
    )

    assert fingerprint[3] == hook_recorded["raises_file_not_found"]
    assert fingerprint == [
        DAGSTER_ENV,
        CODE_LOCATION,
        "raises_file_not_found",
        "FileNotFoundError",
    ]


def test_sensor_fingerprint_unwraps_an_exhausted_transient_retry() -> None:
    """``RetryRequested -> ConnectError`` is fingerprinted as the ConnectError.

    The Sentry hook unwraps the same chain, so both report the transport error.
    """
    from dagster import DagsterEventType, job, op  # noqa: PLC0415
    from httpx2 import ConnectError  # noqa: PLC0415
    from ol_orchestrate.lib.failures import retry_transient_errors  # noqa: PLC0415

    @op
    def unreachable_api():
        with retry_transient_errors(max_retries=1, seconds_to_wait=0):
            msg = "EOF occurred in violation of protocol"
            raise ConnectError(msg)

    @job
    def a_job():
        unreachable_api()

    result = a_job.execute_in_process(raise_on_error=False)
    step_failures = [
        event
        for event in result.all_events
        if event.event_type == DagsterEventType.STEP_FAILURE
    ]

    fingerprint = sentry_fingerprint(
        _context(step_failures), step_failure_of(step_failures)
    )

    assert fingerprint[3] == "ConnectError"


# ── Event-log reads ───────────────────────────────────────────────────────────


def _counting_context(step_failure_events: list[Any]) -> tuple[Any, list[int]]:
    """Build a context that counts how often its step failure events are read."""
    reads = [0]

    def get_step_failure_events() -> list[Any]:
        reads[0] += 1
        return step_failure_events

    context = _context(step_failure_events)
    context.get_step_failure_events = get_step_failure_events
    return context, reads


@pytest.mark.usefixtures("recorded_events")
def test_one_evaluation_costs_one_event_log_read() -> None:
    """RunFailureSensorContext.get_step_failure_events is a database query.

    Dagster implements it as instance.get_records_for_run(of_type=STEP_FAILURE)
    and caches nothing, so a helper that reads it for itself is another round
    trip. This sensor fires once per failed run across every code location, and
    an earlier revision of this module reached ten reads per evaluation by
    letting the fingerprint, the interrupt filter, the title and the detail
    each read independently.

    Counts the whole reporting path a real evaluation takes, so the assertion
    fails on the next helper that starts reading for itself.
    """
    context, reads = _counting_context([_step_failure("some_model", "boom")])

    step_failure_events = context.get_step_failure_events()
    failure = step_failure_of(step_failure_events)
    is_an_interrupted_worker(failure)
    sentry_fingerprint(context, failure)
    capture_run_failure_to_sentry(context, failure)
    error_message(context, step_failure_events, sentry_event_id="cafebabe")

    assert reads == [1]


# ── What a sensor-reported issue says ─────────────────────────────────────────


def test_the_issue_is_titled_after_the_defect() -> None:
    """DAGSTER-2J reached 27,000 events titled "Dagster run failure: __ASSET_JOB".

    Sentry titles a message event with its message. Everything the automation
    sensor materializes runs as ``__ASSET_JOB``, so titling on the job name made
    every such issue read identically -- the exception type existed only inside
    the fingerprint, which the UI does not render.
    """
    context = _context([_step_failure("some_model", "boom", cls_name="ValueError")])

    assert sentry_message(context, _failure_of(context)) == "ValueError: some_model"


def test_the_title_names_the_exception_dagster_wrapped() -> None:
    """Same unwrapping the fingerprint does, so title and grouping agree."""
    context = _context(
        [
            _step_failure(
                "some_model",
                "boom",
                cls_name="DagsterExecutionLoadInputError",
                cause=SimpleNamespace(cls_name="FileNotFoundError", cause=None),
            )
        ]
    )

    assert (
        sentry_message(context, _failure_of(context)) == "FileNotFoundError: some_model"
    )


def test_a_run_with_no_step_failure_says_so_in_the_title() -> None:
    """An OOM kill or a run-monitoring reap has no step and no exception."""
    context = _context([])

    assert (
        sentry_message(context, _failure_of(context))
        == "Dagster run failed with no step failure: a_job"
    )


def test_the_sensor_tags_the_exception_type(
    recorded_events: RecordingTransport,
) -> None:
    """Searchable, which a fingerprint component is not.

    The hook path carries the type in the event's own exception. This path has
    no exception at all, so without the tag "which failures are NoSuchKey" is
    unanswerable for every failure the hook did not report.
    """
    context = _context([_step_failure("some_model", "boom", cls_name="ValueError")])

    capture_run_failure_to_sentry(context, _failure_of(context))

    (event,) = recorded_events.events()
    assert event["tags"]["dagster_exception_type"] == "ValueError"


def test_the_sensor_carries_the_step_error_text(
    recorded_events: RecordingTransport,
) -> None:
    """The traceback the hook would have attached as real frames.

    When the hook does not report -- a code location on an image that predates
    the hook, a DSN it does not have, a worker killed before it ran -- this is
    the only description of the failure that reaches Sentry.
    """
    context = _context(
        [_step_failure("some_model", "NoSuchKey: nope\n\nStack Trace:...")]
    )

    capture_run_failure_to_sentry(context, _failure_of(context))

    (event,) = recorded_events.events()
    failure = event["contexts"]["dagster_step_failure"]
    assert failure["step_key"] == "some_model"
    assert "NoSuchKey: nope" in failure["error"]


def test_the_step_error_text_is_bounded(
    recorded_events: RecordingTransport,
) -> None:
    """Sentry drops an oversized context silently, taking the detail with it."""
    context = _context(
        [_step_failure("some_model", "x" * (MAX_SENTRY_ERROR_LENGTH * 2))]
    )

    capture_run_failure_to_sentry(context, _failure_of(context))

    (event,) = recorded_events.events()
    error = event["contexts"]["dagster_step_failure"]["error"]
    assert len(error) == MAX_SENTRY_ERROR_LENGTH
    assert error.endswith("...")


def test_a_run_with_no_step_failure_falls_back_to_the_run_message(
    recorded_events: RecordingTransport,
) -> None:
    """Same fallback the Slack message uses, for the same reason: without it the
    event says nothing at all about a run that died between steps.
    """
    context = _context([], failure_message="Run worker exited unexpectedly")

    capture_run_failure_to_sentry(context, _failure_of(context))

    (event,) = recorded_events.events()
    failure = event["contexts"]["dagster_step_failure"]
    assert failure["exception_type"] == "run_failure"
    assert failure["error"] == "Run worker exited unexpectedly"


# ── Interrupted workers ───────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "cls_name", ["DagsterExecutionInterruptedError", "KeyboardInterrupt"]
)
def test_a_terminated_worker_is_not_reported_by_the_sensor(cls_name: str) -> None:
    """The before_send filter cannot catch this path.

    ol_orchestrate.lib.sentry.drop_interruptions reads exception.values, which
    only an exception event has. This sensor reports through capture_message, so
    its events carry no exception and sail past the filter -- a SIGTERM'd worker
    was dropped on the hook path and reported on this one (DAGSTER-1R/1S/1T).
    """
    context = _context([_step_failure("some_model", "boom", cls_name=cls_name)])

    assert is_an_interrupted_worker(_failure_of(context)) is True


def test_an_interruption_wrapped_by_dagster_is_still_caught() -> None:
    """The serialized error is Dagster's wrapper with the real type below it."""
    context = _context(
        [
            _step_failure(
                "some_model",
                "boom",
                cls_name="DagsterExecutionStepExecutionError",
                cause=SimpleNamespace(
                    cls_name="DagsterExecutionInterruptedError", cause=None
                ),
            )
        ]
    )

    assert is_an_interrupted_worker(_failure_of(context)) is True


def test_an_ordinary_failure_is_still_reported() -> None:
    context = _context([_step_failure("some_model", "boom", cls_name="ValueError")])

    assert is_an_interrupted_worker(_failure_of(context)) is False


def test_a_run_with_no_step_failure_is_still_reported() -> None:
    """An OOM kill or a run-monitoring reap has no step error to inspect, and is
    exactly the case this sensor exists to catch.
    """
    assert is_an_interrupted_worker(step_failure_of([])) is False


def test_a_step_failure_with_no_error_payload_is_still_reported() -> None:
    failure = SimpleNamespace(
        step_key="some_model", event_specific_data=SimpleNamespace()
    )

    assert is_an_interrupted_worker(step_failure_of([failure])) is False


def test_a_resumed_run_that_then_fails_is_reported() -> None:
    """Regression: run 8bfd8d87 (iceberg_raw_orphan_files_job) was skipped.

    Its first worker was preempted and logged a STEP_FAILURE with
    DagsterExecutionInterruptedError. Run monitoring resumed it, and the new
    worker failed for real. The report was built from the first event, so the
    sensor called the run an interrupted worker and dropped the real failure.
    """
    context = _context(
        [
            _step_failure(
                "orphan_files", "SIGTERM", cls_name="DagsterExecutionInterruptedError"
            ),
            _step_failure(
                "orphan_files",
                "1 objects could not be deleted",
                cls_name="DagsterExecutionStepExecutionError",
                cause=SimpleNamespace(cls_name="RuntimeError", cause=None),
            ),
        ]
    )
    failure = _failure_of(context)

    assert is_an_interrupted_worker(failure) is False
    assert sentry_message(context, failure) == "RuntimeError: orphan_files"


def test_a_real_failure_in_another_step_is_reported() -> None:
    """A real failure logged before another step's interruption still reports.

    Reading the last event instead of the first would fix the resumed run and
    break this one.
    """
    context = _context(
        [
            _step_failure("some_model", "boom", cls_name="ValueError"),
            _step_failure(
                "other_model", "SIGTERM", cls_name="DagsterExecutionInterruptedError"
            ),
        ]
    )
    failure = _failure_of(context)

    assert is_an_interrupted_worker(failure) is False
    assert sentry_message(context, failure) == "ValueError: some_model"


def test_a_run_whose_every_step_was_interrupted_is_not_reported() -> None:
    """Preferring a real failure must not turn an all-interrupted run into one."""
    context = _context(
        [
            _step_failure(
                "some_model", "SIGTERM", cls_name="DagsterExecutionInterruptedError"
            ),
            _step_failure("other_model", "SIGINT", cls_name="KeyboardInterrupt"),
        ]
    )

    assert is_an_interrupted_worker(_failure_of(context)) is True


# ── Interrupted runs and resumes ──────────────────────────────────────────────


def _interrupted_context(failure_message: str = "") -> Any:
    return _context(
        [
            _step_failure(
                "airbyte_sync", "SIGTERM", cls_name="DagsterExecutionInterruptedError"
            ),
            _step_failure(
                "airbyte_sync", "SIGTERM", cls_name="DagsterExecutionInterruptedError"
            ),
        ],
        failure_message=failure_message,
    )


MAX_RESUMES = 3

# What run monitoring logs when it fails a run whose workers kept dying
# (dagster/_daemon/monitoring/run_monitoring.py).
DAEMON_EXHAUSTED_MESSAGE = (
    "Detected run worker status FAILED: 'Run has not completed but K8s job has "
    "no active pods'. Marking run 0123abcd as failed, because it has surpassed "
    "the configured maximum attempts to resume the run: 3."
)


class ResumeCountingInstance:
    """Stands in for the DagsterInstance resume settings and counts reads."""

    def __init__(
        self,
        resume_attempts: int,
        max_resume_attempts: int = MAX_RESUMES,
        *,
        run_monitoring_enabled: bool = True,
    ) -> None:
        self.resume_attempts = resume_attempts
        self.run_monitoring_max_resume_run_attempts = max_resume_attempts
        self.run_monitoring_enabled = run_monitoring_enabled
        self.calls: list[str] = []

    def count_resume_run_attempts(self, run_id: str) -> int:
        self.calls.append(run_id)
        return self.resume_attempts


def _report(
    instance: ResumeCountingInstance, failure: Any, *, failed_on_steps: bool = False
) -> Any:
    return failure_to_report(
        instance, "run-1", failure, failed_on_steps=failed_on_steps
    )


@pytest.mark.parametrize(
    "instance",
    [
        ResumeCountingInstance(0, max_resume_attempts=0),
        ResumeCountingInstance(0, run_monitoring_enabled=False),
    ],
    ids=["no resume attempts configured", "run monitoring off"],
)
def test_an_interrupted_run_is_skipped_where_nothing_resumes_runs(
    instance: ResumeCountingInstance,
) -> None:
    """With nothing to resume it, an interrupted worker is the deploy or drain.

    Matches DagsterInstance.run_will_resume, which checks run_monitoring_enabled
    before the count, so a maximum set with monitoring off resumes nothing.
    """
    assert _report(instance, _failure_of(_interrupted_context())) is None
    assert instance.calls == []


@pytest.mark.parametrize("resume_attempts", [0, 1, MAX_RESUMES])
def test_interrupted_step_pods_under_a_live_worker_are_skipped(
    resume_attempts: int,
) -> None:
    """A preempted or evicted step pod fails the run on its steps.

    The run worker survived, so neither a resume nor running out of them has
    anything to do with it, and the count is not read.
    """
    instance = ResumeCountingInstance(resume_attempts=resume_attempts)

    assert (
        _report(instance, _failure_of(_interrupted_context()), failed_on_steps=True)
        is None
    )
    assert instance.calls == []


def test_a_real_failure_on_its_steps_is_still_reported() -> None:
    instance = ResumeCountingInstance(resume_attempts=0)
    failure = _failure_of(
        _context([_step_failure("some_model", "boom", cls_name="ValueError")])
    )

    assert _report(instance, failure, failed_on_steps=True) == (failure, 0)


def _run_failure_event(failure_reason: RunFailureReason | None) -> Any:
    data = None if failure_reason is None else JobFailureData(None, failure_reason)
    return SimpleNamespace(event_specific_data=data)


@pytest.mark.parametrize(
    ("failure_reason", "expected"),
    [
        (RunFailureReason.STEP_FAILURE, True),
        (RunFailureReason.UNEXPECTED_TERMINATION, False),
        (RunFailureReason.RUN_WORKER_RESTART, False),
        (None, False),
    ],
    ids=["steps failed", "worker interrupted", "worker restarted", "no failure data"],
)
def test_failed_on_its_steps_reads_dagsters_failure_reason(
    failure_reason: RunFailureReason | None, *, expected: bool
) -> None:
    """Built from Dagster's own types so a renamed reason fails here.

    No failure data is what report_run_failed records when called without it,
    as the gRPC server did for run 254815a2.
    """
    assert failed_on_its_steps(_run_failure_event(failure_reason)) is expected


def test_an_interrupted_run_that_ran_out_of_resumes_is_reported() -> None:
    """Regression: run 82b3d642 lost workers to node drains and was skipped."""
    instance = ResumeCountingInstance(resume_attempts=MAX_RESUMES)

    reportable = _report(instance, _failure_of(_interrupted_context()))

    assert reportable is not None
    failure, resume_attempts = reportable
    assert failure is not None
    assert failure.error_type == RESUMES_EXHAUSTED
    assert failure.step_key == "airbyte_sync"
    assert resume_attempts == MAX_RESUMES
    assert instance.calls == ["run-1"]


@pytest.mark.parametrize("resume_attempts", [0, 1, MAX_RESUMES - 1])
def test_an_interrupted_run_that_failed_with_resumes_left_is_reported(
    resume_attempts: int,
) -> None:
    """Regression: run 254815a2 on 2026-11-09 was skipped as an interruption.

    Its resumed worker was interrupted 0.4 s after starting, before Dagster's
    "will be resumed" check was in place, and Dagster failed the run with one of
    three resumes used. Dagster does not fail an interrupted run it will resume,
    so a failed one with attempts left was ended by something else.
    """
    instance = ResumeCountingInstance(resume_attempts=resume_attempts)

    reportable = _report(instance, _failure_of(_interrupted_context()))

    assert reportable is not None
    failure, reported_attempts = reportable
    assert failure is not None
    assert failure.error_type == RUN_NOT_RESUMED
    assert failure.step_key == "airbyte_sync"
    assert reported_attempts == resume_attempts


def test_sentry_gets_the_run_failure_message_for_a_run_not_resumed() -> None:
    """The interruption traceback says nothing about what ended the run."""
    message = "This run has been marked as failed from outside the execution context."
    context = _interrupted_context(failure_message=message)
    reportable = _report(
        ResumeCountingInstance(resume_attempts=1), _failure_of(context)
    )
    assert reportable is not None

    assert sentry_failure_detail(context, reportable[0]) == message


def test_a_run_with_no_step_failure_that_ran_out_of_resumes_is_relabelled() -> None:
    """Every worker died without a step failure (SIGKILL or OOM each time).

    Run monitoring fails the run with "surpassed the configured maximum
    attempts to resume", which was titled as a run with no step failure.
    """
    instance = ResumeCountingInstance(resume_attempts=MAX_RESUMES)

    reportable = _report(instance, step_failure_of([]))

    assert reportable is not None
    failure, resume_attempts = reportable
    assert failure is not None
    assert failure.error_type == RESUMES_EXHAUSTED
    assert failure.step_key == "run"
    assert failure.error is None
    assert resume_attempts == MAX_RESUMES


@pytest.mark.parametrize(
    "instance",
    [
        ResumeCountingInstance(resume_attempts=1),
        ResumeCountingInstance(0, max_resume_attempts=0),
    ],
    ids=["resumes left", "run monitoring off"],
)
def test_a_run_with_no_step_failure_is_otherwise_reported_as_it_is(
    instance: ResumeCountingInstance,
) -> None:
    assert _report(instance, step_failure_of([])) == (None, 0)


@pytest.mark.parametrize("resume_attempts", [0, MAX_RESUMES])
def test_a_real_failure_is_reported_as_it_is_without_counting_resumes(
    resume_attempts: int,
) -> None:
    """A resumed run that then failed in user code keeps its own exception type.

    The resume count is an extra event-log read only an interrupted run, or
    one with no step failure, needs.
    """
    instance = ResumeCountingInstance(resume_attempts=resume_attempts)
    failure = _failure_of(
        _context([_step_failure("some_model", "boom", cls_name="ValueError")])
    )

    assert _report(instance, failure) == (failure, 0)
    assert instance.calls == []


def test_dagster_exposes_the_resume_settings_on_the_instance() -> None:
    """The sensor reads these on context.instance; guard them against API drift."""
    with DagsterInstance.ephemeral() as instance:
        assert instance.count_resume_run_attempts("no-such-run") == 0
        assert instance.run_monitoring_max_resume_run_attempts == 0
        assert instance.run_monitoring_enabled is False


@pytest.mark.parametrize("error_type", [RESUMES_EXHAUSTED, RUN_NOT_RESUMED])
def test_a_relabelled_run_is_titled_and_grouped_as_such(error_type: str) -> None:
    """Titled as the interruption, the issue would read as the step's fault."""
    context = _interrupted_context()
    interrupted = _failure_of(context)
    relabelled = dataclasses.replace(interrupted, error_type=error_type)

    assert sentry_message(context, relabelled) == f"{error_type}: airbyte_sync"
    assert sentry_fingerprint(context, relabelled) != sentry_fingerprint(
        context, interrupted
    )


def test_a_run_with_no_step_failure_that_ran_out_of_resumes_is_titled_as_such() -> None:
    context = _context([], failure_message=DAEMON_EXHAUSTED_MESSAGE)
    exhausted = as_resumes_exhausted(None)

    # There is no step to name, so the title names the job.
    assert sentry_message(context, exhausted) == f"{RESUMES_EXHAUSTED}: a_job"
    assert sentry_fingerprint(context, exhausted) != sentry_fingerprint(context, None)


def _summary(context: Any, failure: Any, resume_attempts: int) -> str | None:
    return summarize_resumes(
        failure,
        resume_attempts,
        context.get_step_failure_events(),
        context.failure_event.message,
    )


def test_the_slack_message_says_the_run_ran_out_of_resumes() -> None:
    """The failure message is kept: a launch error or the max-runtime timeout
    reached on the last attempt is named only there.
    """
    context = _interrupted_context(failure_message="Exceeded maximum runtime")
    summary = _summary(context, as_resumes_exhausted(_failure_of(context)), 3)

    text = _block_text(
        error_message(
            context, context.get_step_failure_events(), resume_summary=summary
        )
    )

    assert "Ran out of resumes" in text
    assert "3 time(s)" in text
    assert "airbyte_sync" in text
    assert "SIGTERM" not in text
    assert "Exceeded maximum runtime" in text


def test_the_slack_message_says_the_run_was_not_resumed() -> None:
    """The run failure message is the only clue to what failed such a run."""
    context = _interrupted_context(
        failure_message=(
            "This run has been marked as failed from outside the execution context."
        )
    )
    failure = dataclasses.replace(_failure_of(context), error_type=RUN_NOT_RESUMED)

    text = _block_text(
        error_message(
            context,
            context.get_step_failure_events(),
            resume_summary=_summary(context, failure, 1),
        )
    )

    assert "Interrupted and not resumed" in text
    assert "1 time(s)" in text
    assert "marked as failed from outside the execution context" in text
    assert "airbyte_sync" in text
    assert "SIGTERM" not in text


def test_the_slack_message_for_workers_that_died_without_a_step_failure() -> None:
    """With no interrupted step to name, the daemon's message says what died."""
    context = _context([], failure_message=DAEMON_EXHAUSTED_MESSAGE)

    text = _block_text(
        error_message(
            context,
            context.get_step_failure_events(),
            resume_summary=_summary(context, as_resumes_exhausted(None), MAX_RESUMES),
        )
    )

    assert "Ran out of resumes" in text
    assert "has no active pods" in text
    assert "Interrupted step(s)" not in text
    assert "No step failure recorded" not in text


def test_the_resume_summary_fits_slacks_text_limit() -> None:
    """A fan-out run can interrupt hundreds of steps; Slack rejects a section
    over 3,000 characters, which would fail the sensor tick. The run failure
    message comes before the step list, so truncation never cuts its fence.
    """
    context = _context(
        [
            _step_failure(
                f"fan_out_step_{n:04d}",
                "SIGTERM",
                cls_name="DagsterExecutionInterruptedError",
            )
            for n in range(400)
        ],
        failure_message="x" * 5000,
    )
    failure = dataclasses.replace(_failure_of(context), error_type=RUN_NOT_RESUMED)

    blocks = error_message(
        context,
        context.get_step_failure_events(),
        resume_summary=_summary(context, failure, 1),
    )

    assert all(
        len(block["text"]["text"]) <= MAX_SLACK_TEXT_LENGTH
        for block in blocks
        if isinstance(block.get("text"), dict)
    )
    text = _block_text(blocks)
    assert "Interrupted and not resumed" in text
    assert text.count("```") == 2


@pytest.mark.parametrize(
    "step_failure_events",
    [[_step_failure("some_model", "boom", cls_name="ValueError")], []],
    ids=["user-code failure", "no step failure"],
)
def test_other_failures_have_no_resume_summary(
    step_failure_events: list[Any],
) -> None:
    context = _context(step_failure_events)

    assert _summary(context, step_failure_of(step_failure_events), 0) is None


def test_the_slack_message_is_unchanged_without_resumes() -> None:
    context = _context([_step_failure("some_model", "boom", cls_name="ValueError")])

    text = _block_text(error_message(context, context.get_step_failure_events()))

    assert "Ran out of resumes" not in text
    assert "boom" in text


# ── Slack rate limiting ───────────────────────────────────────────────────────


class FakeKeyValueStore:
    """The two run-storage cursor calls the rate limiter uses."""

    def __init__(self) -> None:
        self.values: dict[str, str] = {}

    def get_cursor_values(self, keys: set[str]) -> dict[str, str]:
        return {key: self.values[key] for key in keys if key in self.values}

    def set_cursor_values(self, pairs: dict[str, str]) -> None:
        self.values.update(pairs)


def _instance() -> Any:
    return SimpleNamespace(run_storage=FakeKeyValueStore())


def announce(instance: Any, key: str, now: float) -> int | None:
    """Perform a full successful announcement: decide, then commit the window."""
    repeats = repeats_to_announce(instance, key, now)
    if repeats is not None:
        record_announcement(instance, key, now)
    return repeats


def test_a_failure_nobody_has_seen_is_announced() -> None:
    instance = _instance()

    assert repeats_to_announce(instance, "k", 1_000.0) == 0


def test_the_same_failure_repeating_is_not_announced_again() -> None:
    """~27,900 Slack messages for DAGSTER-3 alone, every one of them identical."""
    instance = _instance()
    announce(instance, "k", 1_000.0)

    assert repeats_to_announce(instance, "k", 1_060.0) is None
    assert repeats_to_announce(instance, "k", 1_120.0) is None


def test_the_next_announcement_carries_what_it_swallowed() -> None:
    """One failure and four thousand failures are different situations."""
    instance = _instance()
    announce(instance, "k", 1_000.0)
    for tick in range(4):
        repeats_to_announce(instance, "k", 1_100.0 + tick)

    assert announce(instance, "k", 1_000.0 + 31 * 60) == 4


def test_the_count_resets_after_it_is_reported() -> None:
    instance = _instance()
    announce(instance, "k", 1_000.0)
    repeats_to_announce(instance, "k", 1_100.0)
    later = 1_000.0 + 31 * 60
    announce(instance, "k", later)

    assert announce(instance, "k", later + 31 * 60) == 0


def test_distinct_failures_do_not_silence_each_other() -> None:
    """The key is the Sentry fingerprint, so two defects are two rate limits."""
    instance = _instance()
    announce(instance, "one", 1_000.0)

    assert repeats_to_announce(instance, "two", 1_000.0) == 0


def test_deciding_to_announce_does_not_itself_open_the_window() -> None:
    """A Slack or Vault failure must not silence the next thirty minutes.

    The post is deliberately unguarded so a broken alerting path fails the tick
    loudly. If the window opened before the post, that tick's retry would find a
    record saying the failure had already been announced and suppress it -- and
    every later occurrence with it, until the window expired.
    """
    instance = _instance()

    assert repeats_to_announce(instance, "k", 1_000.0) == 0
    assert instance.run_storage.values == {}, "nothing committed before the post"

    # The tick failed and Dagster retried it.
    assert repeats_to_announce(instance, "k", 1_060.0) == 0, "still announces"


def test_a_failed_post_does_not_lose_the_suppressed_count() -> None:
    """The count survives a failed retry rather than resetting to zero."""
    instance = _instance()
    announce(instance, "k", 1_000.0)
    for tick in range(3):
        repeats_to_announce(instance, "k", 1_100.0 + tick)

    later = 1_000.0 + 31 * 60
    assert repeats_to_announce(instance, "k", later) == 3, "post fails here"

    assert repeats_to_announce(instance, "k", later + 60) == 3, "retry still has it"


def test_suppressions_are_recorded_even_though_announcements_are_not() -> None:
    """The suppress path posts nothing, so it has nothing to fail after."""
    instance = _instance()
    announce(instance, "k", 1_000.0)

    repeats_to_announce(instance, "k", 1_060.0)

    assert instance.run_storage.values["k"] == "1000.0:1"


def test_a_suppressed_repeat_is_named_in_the_next_message() -> None:
    blocks = error_message(
        _context([_step_failure("some_model", "boom")]),
        [_step_failure("some_model", "boom")],
        suppressed_repeats=4_000,
    )

    assert "4000 further failures" in _block_text(blocks)


def test_no_repeat_block_when_there_was_nothing_to_suppress() -> None:
    blocks = error_message(
        _context([_step_failure("some_model", "boom")]),
        [_step_failure("some_model", "boom")],
    )

    assert "further failures" not in _block_text(blocks)


# ── dbt error extraction ──────────────────────────────────────────────────────


def test_get_exception_extracts_dbt_errors() -> None:
    text = (
        "dagster_dbt.errors.DagsterDbtCliRuntimeError: oh no\n"
        "Errors parsed from dbt logs:\n\n"
        "Model my_model failed to compile\n\nStack Trace:\nirrelevant"
    )

    result = get_exception(text)

    assert "*DBT Error:*" in result
    assert "Model my_model failed to compile" in result
    assert "irrelevant" not in result


def test_get_exception_counts_the_failed_dbt_nodes() -> None:
    """Both terminal states count: a test that could not run and one that failed."""
    text = (
        "dagster_dbt.errors.DagsterDbtCliRuntimeError: oh no\n"
        "Errors parsed from dbt logs:\n\n"
        "46 of 65 ERROR accepted_values_gender  [ERROR in 260.14s]\n\n"
        "51 of 65 FAIL 12 not_null_user_username  [FAIL 12 in 4.02s]\n\n"
        "59 of 65 ERROR unique_program_enrollment  [ERROR in 262.23s]\n"
    )

    assert "*DBT Error* (3 failed):" in get_exception(text)


def test_a_run_with_only_assertion_failures_is_still_counted() -> None:
    text = (
        "dagster_dbt.errors.DagsterDbtCliRuntimeError: oh no\n"
        "Errors parsed from dbt logs:\n\n"
        "3 of 65 FAIL 1 not_null_courserun_readable_id  [FAIL 1 in 2.10s]\n\n"
        "4 of 65 FAIL 908 accepted_values_platform  [FAIL 908 in 3.44s]\n"
    )

    assert "*DBT Error* (2 failed):" in get_exception(text)


def test_the_failed_count_reflects_nodes_truncation_drops() -> None:
    """The count is what tells you a truncated list is not the whole story."""
    text = (
        "dagster_dbt.errors.DagsterDbtCliRuntimeError: oh no\n"
        "Errors parsed from dbt logs:\n\n"
        + "".join(
            f"{n} of 99 ERROR test_{n}  [ERROR in 1s]\n" + "x" * 200 + "\n"
            for n in range(1, 41)
        )
    )

    result = get_exception(text)

    assert "*DBT Error* (40 failed):" in result
    assert result.endswith("...```")


def test_get_exception_formats_generic_errors() -> None:
    result = get_exception("ValueError: nope\n\nStack Trace:\nirrelevant")

    assert "*Error:*" in result
    assert "ValueError: nope" in result
    assert "irrelevant" not in result


@pytest.mark.parametrize(("length", "expected"), [(10, 10), (5000, 3000)])
def test_truncate_text_bounds_slack_payloads(length: int, expected: int) -> None:
    assert len(truncate_text("x" * length)) == expected


# ── Definitions ───────────────────────────────────────────────────────────────


def test_sensors_are_defined_without_vault_or_sentry() -> None:
    """Regression: the sensor used to vanish if Vault was unreachable at import."""
    assert sorted(sensor.name for sensor in FAILURE_NOTIFICATION_SENSORS) == [
        "asset_check_failure_sensor",
        "freshness_failure_sensor",
        "run_failure_notification_sensor",
    ]


# ── Asset check alerting ──────────────────────────────────────────────────────


def _evaluation(
    *,
    asset: str,
    check: str = "freshness_check",
    passed: bool,
    severity: Any,
    metadata: dict[str, Any] | None = None,
) -> Any:
    return SimpleNamespace(
        asset_key=SimpleNamespace(to_user_string=lambda: asset),
        check_name=check,
        passed=passed,
        severity=severity,
        metadata=metadata or {},
    )


def _record(storage_id: int, evaluation: Any, run_id: str = "a-run-id") -> Any:
    return SimpleNamespace(
        storage_id=storage_id,
        event_log_entry=SimpleNamespace(
            run_id=run_id,
            dagster_event=SimpleNamespace(event_specific_data=evaluation),
        ),
    )


def _instance_returning(records: list[Any], captured: dict[str, Any]) -> Any:
    # limit/ascending are keyword-only here because the production call site
    # passes them by keyword; positional use would not match reality.
    def get_event_records(_filter: Any, *, limit: int, ascending: bool) -> list[Any]:
        captured["limit"] = limit
        captured["ascending"] = ascending
        return records

    return SimpleNamespace(get_event_records=get_event_records)


def test_collect_keeps_only_error_severity_failures() -> None:
    captured: dict[str, Any] = {}
    records = [
        _record(1, _evaluation(asset="a", passed=False, severity=ERROR)),
        _record(2, _evaluation(asset="b", passed=False, severity=WARN)),
        _record(3, _evaluation(asset="c", passed=True, severity=ERROR)),
    ]

    failures, _ = collect_new_check_failures(
        _instance_returning(records, captured), None
    )

    assert [e.asset_key.to_user_string() for _, e in failures] == ["a"]


def test_collect_announces_the_inventory_only_from_its_own_job() -> None:
    """A materialization run carries the check along; only the schedule reports."""
    lookups: list[str] = []
    job_names = {"inventory": FAILED_PARTITION_JOB_NAME, "ride-along": "__ASSET_JOB"}

    def get_run_by_id(run_id: str) -> Any:
        lookups.append(run_id)
        return SimpleNamespace(job_name=job_names[run_id])

    instance = _instance_returning(
        [
            _record(
                storage_id,
                _evaluation(
                    asset=asset,
                    check=FAILED_PARTITION_CHECK_NAME,
                    passed=False,
                    severity=ERROR,
                ),
                run_id=run_id,
            )
            for storage_id, (asset, run_id) in enumerate(
                [
                    ("a", "ride-along"),
                    ("b", "ride-along"),
                    ("a", "inventory"),
                ],
                start=1,
            )
        ],
        {},
    )
    instance.get_run_by_id = get_run_by_id

    failures, next_cursor = collect_new_check_failures(instance, None)

    assert [run_id for run_id, _ in failures] == ["inventory"]
    assert next_cursor == "3"
    # One read per run, not per evaluation.
    assert lookups == ["ride-along", "inventory"]


def test_collect_drops_an_inventory_evaluation_whose_run_is_gone() -> None:
    """Without the run there is no saying which job it was, so it is not announced."""
    instance = _instance_returning(
        [
            _record(
                1,
                _evaluation(
                    asset="a",
                    check=FAILED_PARTITION_CHECK_NAME,
                    passed=False,
                    severity=ERROR,
                ),
            )
        ],
        {},
    )
    instance.get_run_by_id = lambda _run_id: None

    failures, next_cursor = collect_new_check_failures(instance, None)

    assert failures == []
    assert next_cursor == "1"


def test_collect_pairs_each_failure_with_its_run_id() -> None:
    """The run_id must survive alongside the evaluation for Slack to link to it."""
    captured: dict[str, Any] = {}
    records = [
        _record(1, _evaluation(asset="a", passed=False, severity=ERROR), run_id="r1"),
        _record(2, _evaluation(asset="b", passed=False, severity=ERROR), run_id="r2"),
    ]

    failures, _ = collect_new_check_failures(
        _instance_returning(records, captured), None
    )

    assert [run_id for run_id, _ in failures] == ["r1", "r2"]


def test_collect_reads_oldest_first_so_a_backlog_cannot_be_skipped() -> None:
    """Regression: a full batch must not strand the events older than it.

    Reading descending returns the *newest* batch above the cursor; advancing
    past it permanently drops every older event once a backlog exceeds
    CHECK_EVALUATIONS_PER_TICK.
    """
    captured: dict[str, Any] = {}
    backlog = [
        _record(
            storage_id,
            _evaluation(asset=f"asset_{storage_id}", passed=False, severity=ERROR),
        )
        for storage_id in range(1, CHECK_EVALUATIONS_PER_TICK + 1)
    ]

    failures, next_cursor = collect_new_check_failures(
        _instance_returning(backlog, captured), 0
    )

    assert captured["ascending"] is True, "descending order silently drops backlog"
    assert captured["limit"] == CHECK_EVALUATIONS_PER_TICK
    # One Slack message's worth, with the cursor on the last failure returned,
    # so the rest of the batch is read again next tick rather than dropped.
    assert len(failures) == MAX_FAILURES_PER_MESSAGE
    assert next_cursor == str(backlog[MAX_FAILURES_PER_MESSAGE - 1].storage_id)


def test_collect_reads_past_passing_checks_to_the_end_of_the_batch() -> None:
    """Most evaluations pass, so a tick has to scan far more than it reports."""
    captured: dict[str, Any] = {}
    batch = [
        _record(storage_id, _evaluation(asset="a", passed=True, severity=ERROR))
        for storage_id in range(1, CHECK_EVALUATIONS_PER_TICK)
    ]
    batch.append(
        _record(
            CHECK_EVALUATIONS_PER_TICK,
            _evaluation(asset="b", passed=False, severity=ERROR),
        )
    )

    failures, next_cursor = collect_new_check_failures(
        _instance_returning(batch, captured), 0
    )

    assert len(failures) == 1
    assert next_cursor == str(CHECK_EVALUATIONS_PER_TICK)


def test_a_full_batch_of_failures_stays_within_slacks_block_limit() -> None:
    """Regression: Slack rejects chat.postMessage payloads over 50 blocks.

    asset_check_failure_message adds one header block on top of one detail
    block per failure, so a full MAX_FAILURES_PER_MESSAGE-sized message
    of failures must leave room for that header.
    """
    failures = [
        _check_failure(f"run-{i}", f"asset_{i}")
        for i in range(MAX_FAILURES_PER_MESSAGE)
    ]

    blocks = asset_check_failure_message(failures)

    assert len(blocks) <= 50


def test_collect_advances_cursor_even_when_nothing_failed() -> None:
    """A batch of passing checks must not be re-scanned forever."""
    captured: dict[str, Any] = {}
    records = [_record(7, _evaluation(asset="a", passed=True, severity=ERROR))]

    failures, next_cursor = collect_new_check_failures(
        _instance_returning(records, captured), None
    )

    assert failures == []
    assert next_cursor == "7"


def test_collect_reports_no_cursor_when_there_is_nothing_new() -> None:
    failures, next_cursor = collect_new_check_failures(_instance_returning([], {}), 42)

    assert failures == []
    assert next_cursor is None


def test_a_fresh_cursor_starts_after_the_newest_evaluation() -> None:
    """Regression: an empty cursor used to replay the whole event history.

    ``after_cursor=None`` reads from the start of the event log, and instigator
    state is keyed on the code location, so moving the sensor started it with no
    cursor and every historical check failure went to Slack again.
    """
    captured: dict[str, Any] = {}
    newest = _record(9001, _evaluation(asset="a", passed=False, severity=ERROR))

    cursor = latest_check_evaluation_cursor(_instance_returning([newest], captured))

    assert cursor == "9001"
    assert captured == {"limit": 1, "ascending": False}


def test_a_fresh_cursor_with_no_evaluations_still_reports_the_first_one() -> None:
    assert latest_check_evaluation_cursor(_instance_returning([], {})) == "-1"


def test_the_first_tick_only_initializes_the_cursor() -> None:
    """Nothing is read past the initialization, so nothing reaches Slack."""
    from dagster import DagsterInstance, build_sensor_context  # noqa: PLC0415

    with DagsterInstance.ephemeral() as instance:
        context = build_sensor_context(instance=instance)
        asset_check_failure_sensor(context)

        assert context.cursor == "-1"


def test_the_first_tick_with_history_posts_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A fresh cursor over existing failures skips them rather than posting them.

    This is the case the move into ``delivery`` actually hits: production has
    months of check evaluations and the new location starts with no cursor.
    """
    from dagster import DagsterInstance, build_sensor_context  # noqa: PLC0415
    from ol_orchestrate.sensors import failure_notification  # noqa: PLC0415

    def no_slack(**_: Any) -> Any:
        pytest.fail("the first tick must not build a Slack client")

    monkeypatch.setattr(failure_notification, "WebClient", no_slack)
    monkeypatch.setattr(
        failure_notification, "latest_check_evaluation_cursor", lambda _: "9001"
    )

    with DagsterInstance.ephemeral() as instance:
        context = build_sensor_context(instance=instance)
        asset_check_failure_sensor(context)

        assert context.cursor == "9001"


def _check_failure(
    run_id: str,
    asset: str,
    metadata: dict[str, Any] | None = None,
    check_name: str = "freshness_check",
    description: str | None = None,
) -> tuple[str, Any]:
    return (
        run_id,
        SimpleNamespace(
            asset_key=SimpleNamespace(to_user_string=lambda: asset),
            check_name=check_name,
            metadata=metadata or {},
            description=description,
        ),
    )


@pytest.mark.parametrize("status", ["error", "fail"])
def test_dbt_test_failures_are_left_to_the_run_failure_sensor(status: str) -> None:
    """Regression: a failing dbt test was announced twice, and the second
    message named the check without the cause.

    An accepted_values check on a gender column read as invalid production data
    when the test had errored on ICEBERG_CANNOT_OPEN_SPLIT before evaluating
    anything. dbt build exits non-zero on either status, so the run fails and
    the run failure sensor reports it with dbt's own error text.
    """
    evaluation = _check_failure(
        "run-1",
        "mart/x",
        {"status": status, "unique_id": "test.open_learning.x", "invocation_id": "abc"},
    )[1]

    assert is_reported_by_the_run_failure_sensor(evaluation) is True


def test_a_native_check_recording_its_own_status_is_reported_here() -> None:
    """``status`` is caller-defined, so it cannot identify a check as dbt's.

    A native check is free to record {"status": "unhealthy"}, and no run failure
    stands behind it -- dropping it would silence it everywhere.
    """
    evaluation = _check_failure("run-1", "mart/x", {"status": "unhealthy"})[1]

    assert is_reported_by_the_run_failure_sensor(evaluation) is False


@pytest.mark.parametrize(
    "metadata",
    [
        {"unique_id": "test.open_learning.x", "invocation_id": "abc"},
        {"status": "fail", "invocation_id": "abc"},
        {"status": "fail", "unique_id": "test.open_learning.x"},
    ],
)
def test_a_partial_dbt_signature_is_not_enough_to_drop_a_check(
    metadata: dict[str, Any],
) -> None:
    evaluation = _check_failure("run-1", "mart/x", metadata)[1]

    assert is_reported_by_the_run_failure_sensor(evaluation) is False


def test_freshness_checks_are_still_reported_here() -> None:
    """These have no run behind them at all, so nothing else will report them.

    Their passed=False genuinely means the asset is stale, and dagster-dbt's
    node status -- the marker for a dbt-sourced check -- is absent.
    """
    evaluation = _check_failure("run-1", "mart/enrollments")[1]

    assert is_reported_by_the_run_failure_sensor(evaluation) is False


def test_a_check_with_no_metadata_at_all_is_reported_here() -> None:
    """A native Dagster asset check need not attach metadata, and a failing one
    does not fail its run the way a dbt test does.
    """
    evaluation = SimpleNamespace(metadata=None)

    assert is_reported_by_the_run_failure_sensor(evaluation) is False


def test_collect_drops_dbt_tests_but_keeps_freshness_checks() -> None:
    """The filter has to run inside the collector, not the formatter, or the
    sensor posts an empty message for a batch of nothing but dbt tests.
    """
    records = [
        _record(1, _evaluation(asset="mart/x", passed=False, severity=ERROR)),
        _record(
            2,
            _evaluation(
                asset="mart/y",
                passed=False,
                severity=ERROR,
                metadata={
                    "status": "error",
                    "unique_id": "test.open_learning.y",
                    "invocation_id": "abc",
                },
            ),
        ),
    ]

    failures, next_cursor = collect_new_check_failures(
        _instance_returning(records, {}), None
    )

    assert [e.asset_key.to_user_string() for _, e in failures] == ["mart/x"]
    # The cursor still advances past the dropped record, or it is rescanned.
    assert next_cursor == "2"


def test_asset_check_failure_message_lists_each_failed_check() -> None:
    failures = [
        _check_failure("run-1", "mart/enrollments"),
        _check_failure("run-2", "reporting/revenue"),
    ]

    blocks = asset_check_failure_message(failures)

    text = _block_text(blocks)
    assert "mart/enrollments" in text
    assert "reporting/revenue" in text
    assert "(2)" in blocks[0]["text"]["text"]


def test_asset_check_failure_message_links_each_check_to_its_own_run() -> None:
    """Regression: each check must link to the run that surfaced it, not the
    generic asset graph -- a batch of failures can span multiple runs.
    """
    failures = [
        _check_failure("run-1", "mart/enrollments"),
        _check_failure("run-2", "reporting/revenue"),
    ]

    blocks = asset_check_failure_message(failures)

    detail_blocks = [b for b in blocks if b["type"] == "section"]
    urls = [b["accessory"]["url"] for b in detail_blocks]
    assert urls == [
        f"{dagster_url}/runs/run-1",
        f"{dagster_url}/runs/run-2",
    ]


# ── Metadata rendering ────────────────────────────────────────────────────────


def test_asset_check_failure_message_renders_the_checks_description() -> None:
    """Regression: a freshness check's own summary -- e.g. how overdue an
    asset is -- named nothing but the check, leaving the substance a click
    away.
    """
    failures = [
        _check_failure(
            "run-1",
            "mart/enrollments",
            description="Asset is overdue for an update. The last update was "
            "3 days ago, which is past the allowed distance of 1 day ago.",
        )
    ]

    blocks = asset_check_failure_message(failures)

    assert "overdue for an update" in _block_text(blocks)


def test_asset_check_failure_message_renders_a_bounded_slice_of_metadata() -> None:
    """Scalar metadata a check computed -- the substance Copilot's PR #2565
    review flagged as unreachable from Slack -- renders inline.
    """
    failures = [
        _check_failure(
            "run-1",
            "mart/enrollments",
            metadata={
                "failed_partitions": MetadataValue.int(42),
                "recovery": MetadataValue.md("Re-materialize the failed keys."),
            },
        )
    ]

    blocks = asset_check_failure_message(failures)

    text = _block_text(blocks)
    assert "failed_partitions" in text
    assert "42" in text
    assert "Re-materialize the failed keys." in text


def test_format_check_metadata_skips_structured_values() -> None:
    """JSON and other structured metadata stays in the UI -- rendering it
    inline is how a notification for 49 failures becomes unreadable.
    """
    text = format_check_metadata(
        {
            "sample": MetadataValue.json(["p1", "p2", "p3"]),
            "sample_truncated": MetadataValue.bool(True),
        }
    )

    assert "sample_truncated" in text
    assert "p1" not in text


def test_format_check_metadata_bounds_entry_count() -> None:
    """A check with many scalar metadata keys still gets a bounded message,
    not the whole mapping.
    """
    metadata = {
        f"key_{i}": MetadataValue.int(i)
        for i in range(MAX_METADATA_ENTRIES_PER_FAILURE + 5)
    }

    text = format_check_metadata(metadata)

    assert len(text.splitlines()) == MAX_METADATA_ENTRIES_PER_FAILURE


def test_format_check_metadata_renders_a_timestamp_as_an_iso_datetime() -> None:
    """Freshness checks report timing as unix timestamps; a raw float reads
    as noise next to the run link, so it renders as a readable datetime.
    """
    text = format_check_metadata({"dagster/fresh_until": MetadataValue.timestamp(0.0)})

    assert "1970-01-01" in text


def test_format_check_metadata_handles_no_metadata() -> None:
    assert format_check_metadata(None) == ""
    assert format_check_metadata({}) == ""


def test_asset_check_failure_message_caps_the_composed_detail_text() -> None:
    """Regression (Copilot, PR #2568): per-field limits bound each value, but
    not an unbounded metadata *key* or the sum of several fields together. A
    section block over Slack's 3,000-character text limit fails the whole
    chat.postMessage call -- and by then the sensor has already advanced its
    cursor past the batch, permanently dropping it.
    """
    failures = [
        _check_failure(
            "run-1",
            "mart/enrollments",
            description="x" * MAX_SLACK_TEXT_LENGTH,
            metadata={
                "a" * 500: MetadataValue.text("x" * 500),
                "b" * 500: MetadataValue.text("x" * 500),
                "c" * 500: MetadataValue.text("x" * 500),
            },
        )
    ]

    blocks = asset_check_failure_message(failures)

    detail_block = next(b for b in blocks if b["type"] == "section")
    assert len(detail_block["text"]["text"]) <= MAX_SLACK_TEXT_LENGTH


# ── Freshness failures ────────────────────────────────────────────────────────


def _freshness_change(path: list[str], new: str, previous: str) -> Any:
    from dagster._core.definitions.freshness import (  # noqa: PLC0415
        FreshnessState,
        FreshnessStateChange,
    )

    return FreshnessStateChange(
        key=AssetKey(path),
        new_state=FreshnessState(new),
        previous_state=FreshnessState(previous),
        state_change_timestamp=1_760_000_000.0,
    )


def test_freshness_failure_sensor_posts_each_asset_that_turns_fail(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Read from a real event log, so the runless FRESHNESS_STATE_CHANGE events
    the freshness daemon writes are what the sensor queries.
    """
    from dagster import build_sensor_context  # noqa: PLC0415
    from ol_orchestrate.sensors import failure_notification  # noqa: PLC0415

    posted: list[dict[str, Any]] = []

    class _Slack:
        def __init__(self, **_: Any) -> None: ...

        def chat_postMessage(self, **kwargs: Any) -> None:  # noqa: N802
            posted.append(kwargs)

    monkeypatch.setattr(failure_notification, "WebClient", _Slack)
    monkeypatch.setattr(failure_notification, "get_slack_token", lambda: "token")
    # A lookback into the future puts "before" outside it, as a change from
    # before the lookback window would be.
    monkeypatch.setattr(
        failure_notification, "FRESHNESS_FIRST_TICK_LOOKBACK_SECONDS", -3600
    )

    with DagsterInstance.ephemeral() as instance:
        instance.report_runless_asset_event(
            _freshness_change(["mart", "before"], "FAIL", "PASS")
        )
        context = build_sensor_context(instance=instance)
        freshness_failure_sensor(context)
        initialized = context.cursor
        assert initialized not in {None, "-1"}
        assert posted == []

        for change in [
            _freshness_change(["mart", "stale"], "FAIL", "PASS"),
            _freshness_change(["mart", "recovered"], "PASS", "FAIL"),
            _freshness_change(["reporting", "warned"], "FAIL", "WARN"),
        ]:
            instance.report_runless_asset_event(change)
        context = build_sensor_context(instance=instance, cursor=initialized)
        freshness_failure_sensor(context)

        assert len(posted) == 1
        text = _block_text(posted[0]["blocks"])
        # Older than the lookback: history, not news.
        assert "mart/before" not in text
        assert "mart/stale" in text
        assert "reporting/warned" in text
        assert "(was WARN)" in text
        assert "mart/recovered" not in text
        assert "Last materialized: never" in text

        context = build_sensor_context(instance=instance, cursor=context.cursor)
        freshness_failure_sensor(context)
        assert len(posted) == 1


def test_a_failure_written_before_the_first_tick_is_still_announced() -> None:
    """The daemon writes a model's first state as soon as lakehouse loads with
    its policy, which can be before delivery's sensor first ticks, and it never
    writes that state again.
    """
    with DagsterInstance.ephemeral() as instance:
        instance.report_runless_asset_event(
            _freshness_change(["mart", "stale_at_deploy"], "FAIL", "UNKNOWN")
        )

        cursor = first_freshness_cursor(instance)
        failures, _ = collect_new_freshness_failures(instance, int(cursor))

    assert cursor == "-1"
    assert [
        r.event_log_entry.dagster_event.event_specific_data.key.path for r in failures
    ] == [["mart", "stale_at_deploy"]]


def test_a_failure_that_recovered_in_the_same_batch_is_not_announced() -> None:
    records = [
        _record(1, _freshness_change(["mart", "recovered"], "FAIL", "PASS")),
        _record(2, _freshness_change(["mart", "still_stale"], "FAIL", "PASS")),
        _record(3, _freshness_change(["mart", "recovered"], "PASS", "FAIL")),
    ]

    failures, next_cursor = collect_new_freshness_failures(
        _instance_returning(records, {}), 0
    )

    assert [f.storage_id for f in failures] == [2]
    assert next_cursor == "3"


@pytest.mark.parametrize("split_across_ticks", [False, True])
def test_a_failure_back_from_a_policy_reload_is_not_announced_again(
    split_across_ticks: bool,  # noqa: FBT001
) -> None:
    """Production sequence on every lakehouse reload for dim_concept, which the
    ml location also references: FAIL -> NOT_APPLICABLE, then 30 seconds later
    NOT_APPLICABLE -> FAIL. The two can land in one tick's batch or in two, and
    so can the change that put the asset into FAIL in the first place.
    """
    with DagsterInstance.ephemeral() as instance:
        for change in [
            _freshness_change(["dimensional", "flapped"], "FAIL", "PASS"),
            _freshness_change(["dimensional", "was_passing"], "PASS", "UNKNOWN"),
        ]:
            instance.report_runless_asset_event(change)
        cursor = latest_event_cursor(instance, DagsterEventType.FRESHNESS_STATE_CHANGE)

        for change in [
            _freshness_change(["dimensional", "flapped"], "NOT_APPLICABLE", "FAIL"),
            _freshness_change(["dimensional", "was_passing"], "NOT_APPLICABLE", "PASS"),
            # Started failing within the tick before the reload: news once.
            _freshness_change(["dimensional", "failed_just_before"], "FAIL", "PASS"),
            _freshness_change(
                ["dimensional", "failed_just_before"], "NOT_APPLICABLE", "FAIL"
            ),
        ]:
            instance.report_runless_asset_event(change)
        announced = []
        if split_across_ticks:
            failures, next_cursor = collect_new_freshness_failures(
                instance, int(cursor)
            )
            announced += failures
            assert next_cursor is not None
            cursor = next_cursor
        for change in [
            _freshness_change(["dimensional", "flapped"], "FAIL", "NOT_APPLICABLE"),
            # Passing before the reload, failing after it: news.
            _freshness_change(["dimensional", "was_passing"], "FAIL", "NOT_APPLICABLE"),
            # A policy new in this reload that starts out failing: news.
            _freshness_change(["dimensional", "new_policy"], "FAIL", "NOT_APPLICABLE"),
            _freshness_change(
                ["dimensional", "failed_just_before"], "FAIL", "NOT_APPLICABLE"
            ),
        ]:
            instance.report_runless_asset_event(change)
        failures, _ = collect_new_freshness_failures(instance, int(cursor))
        announced += failures

    assert [
        r.event_log_entry.dagster_event.event_specific_data.key.path[-1]
        for r in announced
    ] == ["failed_just_before", "was_passing", "new_policy"]


def test_freshness_failure_message_links_each_asset() -> None:
    change = _freshness_change(["mart", "a b"], "FAIL", "PASS")

    blocks = freshness_failure_message([(change, 0.0)])

    detail = next(b for b in blocks if b["type"] == "section")
    assert detail["accessory"]["url"] == f"{dagster_url}/assets/mart/a%20b"
    assert "1970-01-01 00:00 UTC" in detail["text"]["text"]


def test_collect_new_freshness_failures_caps_one_message() -> None:
    backlog = [
        _record(
            storage_id, _freshness_change(["mart", str(storage_id)], "FAIL", "PASS")
        )
        for storage_id in range(1, MAX_FAILURES_PER_MESSAGE + 10)
    ]

    failures, next_cursor = collect_new_freshness_failures(
        _instance_returning(backlog, {}), 0
    )

    assert len(failures) == MAX_FAILURES_PER_MESSAGE
    assert next_cursor == str(MAX_FAILURES_PER_MESSAGE)
    assert (
        len(
            freshness_failure_message(
                [
                    (r.event_log_entry.dagster_event.event_specific_data, None)
                    for r in failures
                ]
            )
        )
        <= 50
    )
