"""End-to-end tests for edxorg_upstream_changes_sensor against a real (ephemeral)
Dagster instance -- not mocked -- so the retry state machine is validated
against Dagster's own run-records/cursor semantics, not our assumptions about
them.
"""

import json

import dagster as dg
import pytest
from dagster._core.test_utils import create_run_for_test
from data_loading.defs.ingestion.sensor import (
    _BATCH_ID_TAG,
    edxorg_s3_ingest_job,
    edxorg_upstream_changes_sensor,
)
from ol_orchestrate.lib.constants import EDXORG_DB_TABLES

# Postgres run storage indexes run_tags(key, value) unconditionally (the
# dagster schema's mysql_length hint on that index is MySQL-only); a btree
# index row over ~2712 bytes fails outright on Postgres.
_POSTGRES_BTREE_INDEX_ROW_LIMIT = 2712

_TABLE_A_KEY = dg.AssetKey(["edxorg", "raw_data", "db_table", "auth_user"])
_TABLE_B_KEY = dg.AssetKey(
    ["edxorg", "raw_data", "db_table", "student_courseenrollment"]
)


@dg.asset(key=_TABLE_A_KEY)
def _archive_table_a() -> None: ...


@dg.asset(key=_TABLE_B_KEY)
def _archive_table_b() -> None: ...


_TEST_DEFINITIONS = dg.Definitions(
    assets=[_archive_table_a, _archive_table_b],
    jobs=[edxorg_s3_ingest_job],
    sensors=[edxorg_upstream_changes_sensor],
)


@pytest.fixture
def instance() -> dg.DagsterInstance:
    return dg.DagsterInstance.ephemeral()


def _evaluate(
    instance: dg.DagsterInstance,
    cursor: str | None,
    definitions: dg.Definitions = _TEST_DEFINITIONS,
) -> tuple[dg.RunRequest | dg.SkipReason, str | None]:
    """Run one sensor tick and return (result, cursor to pass to the next tick).

    Goes through evaluate_tick, the path the sensor daemon takes, rather than
    calling the sensor function directly. A direct call skips Dagster's checks
    on the result: the multi_asset_sensor this replaced passed every test here
    while each production tick that requested a run failed one of those checks.
    """
    with dg.build_sensor_context(
        instance=instance, cursor=cursor, definitions=definitions
    ) as context:
        data = edxorg_upstream_changes_sensor.evaluate_tick(context)
    if data.run_requests:
        (run_request,) = data.run_requests
        return run_request, data.cursor
    return dg.SkipReason(data.skip_message), data.cursor


def _create_attempt(
    instance: dg.DagsterInstance,
    run_request: dg.RunRequest,
    status: dg.DagsterRunStatus,
) -> None:
    """Simulate the daemon launching run_request's run and it reaching status."""
    create_run_for_test(
        instance,
        job_name=edxorg_s3_ingest_job.name,
        tags=dict(run_request.tags),
        status=status,
    )


def test_no_new_materializations_skips(instance: dg.DagsterInstance) -> None:
    result, _ = _evaluate(instance, cursor=None)
    assert isinstance(result, dg.SkipReason)


def test_new_materialization_fires_run_request(instance: dg.DagsterInstance) -> None:
    dg.materialize([_archive_table_a], instance=instance)
    result, _ = _evaluate(instance, cursor=None)
    assert isinstance(result, dg.RunRequest)
    assert result.run_key is not None
    assert result.run_key.endswith("__attempt0")


def test_no_run_yet_launched_re_requests_the_same_key(
    instance: dg.DagsterInstance,
) -> None:
    """The bug this fixes: cursors used to advance before the run was known to
    succeed. If the daemon hasn't actually launched a run for the first
    request yet (no run record exists), the next tick must not invent a new
    attempt number or lose track of the batch -- it re-requests the same key.
    """
    dg.materialize([_archive_table_a], instance=instance)
    first, cursor = _evaluate(instance, cursor=None)
    assert isinstance(first, dg.RunRequest)

    second, _ = _evaluate(instance, cursor=cursor)
    assert isinstance(second, dg.RunRequest)
    assert second.run_key == first.run_key


def test_failed_run_is_retried_with_a_fresh_run_key(
    instance: dg.DagsterInstance,
) -> None:
    dg.materialize([_archive_table_a], instance=instance)
    first, cursor = _evaluate(instance, cursor=None)
    assert isinstance(first, dg.RunRequest)
    _create_attempt(instance, first, dg.DagsterRunStatus.FAILURE)

    second, cursor = _evaluate(instance, cursor=cursor)
    assert isinstance(second, dg.RunRequest)
    assert second.run_key != first.run_key
    assert second.run_key.endswith("__attempt1")
    # Same batch (same upstream materialization), not a coincidentally-new one.
    assert second.tags[_BATCH_ID_TAG] == first.tags[_BATCH_ID_TAG]

    # And it keeps retrying on repeated failure.
    _create_attempt(instance, second, dg.DagsterRunStatus.FAILURE)
    third, _ = _evaluate(instance, cursor=cursor)
    assert isinstance(third, dg.RunRequest)
    assert third.run_key.endswith("__attempt2")


def test_successful_run_advances_cursor_and_stops_retrying(
    instance: dg.DagsterInstance,
) -> None:
    dg.materialize([_archive_table_a], instance=instance)
    first, cursor = _evaluate(instance, cursor=None)
    assert isinstance(first, dg.RunRequest)
    _create_attempt(instance, first, dg.DagsterRunStatus.SUCCESS)

    second, cursor = _evaluate(instance, cursor=cursor)
    assert isinstance(second, dg.SkipReason)

    # Cursor genuinely advanced -- a third tick with no new data also skips.
    third, _ = _evaluate(instance, cursor=cursor)
    assert isinstance(third, dg.SkipReason)


def test_in_flight_run_is_not_retried(instance: dg.DagsterInstance) -> None:
    dg.materialize([_archive_table_a], instance=instance)
    first, cursor = _evaluate(instance, cursor=None)
    assert isinstance(first, dg.RunRequest)
    _create_attempt(instance, first, dg.DagsterRunStatus.STARTED)

    second, _ = _evaluate(instance, cursor=cursor)
    assert isinstance(second, dg.SkipReason)


def test_new_materialization_during_an_in_flight_run_waits(
    instance: dg.DagsterInstance,
) -> None:
    """A materialization landing mid-run makes a new batch id. It must still wait
    for the running ingest, since two runs from the same dlt cursor append the
    same files twice.
    """
    dg.materialize([_archive_table_a], instance=instance)
    first, cursor = _evaluate(instance, cursor=None)
    assert isinstance(first, dg.RunRequest)
    _create_attempt(instance, first, dg.DagsterRunStatus.STARTED)

    dg.materialize([_archive_table_a], instance=instance)
    second, _ = _evaluate(instance, cursor=cursor)
    assert isinstance(second, dg.SkipReason)


def test_run_launched_by_hand_blocks_a_launch(instance: dg.DagsterInstance) -> None:
    dg.materialize([_archive_table_a], instance=instance)
    create_run_for_test(
        instance,
        job_name=edxorg_s3_ingest_job.name,
        status=dg.DagsterRunStatus.STARTED,
    )

    result, _ = _evaluate(instance, cursor=None)
    assert isinstance(result, dg.SkipReason)


def test_multi_asset_sensor_cursor_reads_as_nothing_ingested(
    instance: dg.DagsterInstance,
) -> None:
    """Production's stored cursor was written by the multi_asset_sensor version,
    keyed by str(AssetKey) with [partition, storage_id, trailing] values. The
    first tick after deploy must launch an ingest, not fail to parse it or treat
    the upstream materializations as already ingested. Once that ingest
    succeeds, the cursor holds only this sensor's own keys.
    """
    dg.materialize([_archive_table_a, _archive_table_b], instance=instance)
    records = {
        key: instance.fetch_materializations(key, limit=1).records[0]
        for key in (_TABLE_A_KEY, _TABLE_B_KEY)
    }
    legacy_cursor = json.dumps(
        {str(key): [None, r.storage_id, {}] for key, r in records.items()}
    )

    first, cursor = _evaluate(instance, cursor=legacy_cursor)
    assert isinstance(first, dg.RunRequest)
    _create_attempt(instance, first, dg.DagsterRunStatus.SUCCESS)

    second, cursor = _evaluate(instance, cursor=cursor)
    assert isinstance(second, dg.SkipReason)
    assert cursor is not None
    assert json.loads(cursor) == {
        key.to_user_string(): r.storage_id for key, r in records.items()
    }


def test_new_materialization_during_a_failure_retries_the_combined_batch(
    instance: dg.DagsterInstance,
) -> None:
    """A second table materializing while the first is being retried should
    fold into one combined-batch retry, not race/duplicate.
    """
    dg.materialize([_archive_table_a], instance=instance)
    first, cursor = _evaluate(instance, cursor=None)
    assert isinstance(first, dg.RunRequest)
    _create_attempt(instance, first, dg.DagsterRunStatus.FAILURE)

    dg.materialize([_archive_table_b], instance=instance)
    second, _ = _evaluate(instance, cursor=cursor)
    assert isinstance(second, dg.RunRequest)
    # A fresh batch (now includes table B too) -- first attempt at THIS batch.
    assert second.run_key.endswith("__attempt0")
    assert second.tags[_BATCH_ID_TAG] != first.tags[_BATCH_ID_TAG]


def test_batch_id_and_run_key_stay_under_postgres_index_limit_at_full_scale(
    instance: dg.DagsterInstance,
) -> None:
    """All 44 monitored tables materializing in one tick -- the realistic
    worst case, since no full run has ever completed and the first backfill
    across every table could land in the same window -- must not produce a
    tag/run_key long enough to fail run creation on Postgres run storage.
    """
    assets = [
        dg.asset(key=dg.AssetKey(["edxorg", "raw_data", "db_table", table]))(
            lambda: None
        )
        for table in EDXORG_DB_TABLES
    ]
    definitions = dg.Definitions(
        assets=assets,
        jobs=[edxorg_s3_ingest_job],
        sensors=[edxorg_upstream_changes_sensor],
    )
    dg.materialize(assets, instance=instance)

    result, _ = _evaluate(instance, cursor=None, definitions=definitions)

    assert isinstance(result, dg.RunRequest)
    assert len(result.run_key) < _POSTGRES_BTREE_INDEX_ROW_LIMIT
    assert len(result.tags[_BATCH_ID_TAG]) < _POSTGRES_BTREE_INDEX_ROW_LIMIT
    # Fixed-length hash regardless of how many tables are in the batch.
    assert len(result.tags[_BATCH_ID_TAG]) == 64
