"""The OVS discovery sensor's run keys across a stale delete and a re-add."""

import json

import pytest
from dagster import (
    AssetMaterialization,
    DagsterInstance,
    DagsterRunStatus,
    MetadataValue,
    SensorResult,
    build_sensor_context,
)
from dagster._core.test_utils import create_run_for_test
from delivery.assets.ovs_videos import video_api_key
from delivery.sensors.ovs_videos import (
    OVS_DELETE_JOB_NAME,
    STALE_CLEANUP_TAG,
    ovs_videos_discovery_sensor,
)

PARTITIONS = "ovs_video_ids"
VIDEO = "video-a"
OTHER_VIDEO = "video-b"


@pytest.fixture
def instance():
    with DagsterInstance.ephemeral() as ephemeral:
        yield ephemeral


def _report_api(instance: DagsterInstance, hashes: dict[str, str]) -> None:
    instance.report_runless_asset_event(
        AssetMaterialization(
            asset_key=video_api_key,
            metadata={"video_content_hashes": MetadataValue.json(hashes)},
        )
    )


def _tick(instance: DagsterInstance, cursor: str | None) -> SensorResult:
    """Evaluate the sensor once and apply its partition adds, as the daemon does.

    :param instance: The Dagster instance the sensor reads.
    :param cursor: The cursor the previous tick returned.
    :returns: The sensor's result.
    :rtype: SensorResult
    """
    result = ovs_videos_discovery_sensor(
        build_sensor_context(instance=instance, cursor=cursor)
    )
    assert isinstance(result, SensorResult)
    for request in result.dynamic_partitions_requests or []:
        instance.add_dynamic_partitions(PARTITIONS, list(request.partition_keys))
    return result


def _run_keys(result: SensorResult) -> dict[str, str]:
    return {request.partition_key: request.run_key for request in result.run_requests}


def _stale_delete(instance: DagsterInstance, partition_key: str) -> str:
    """Record a successful stale-cleanup delete and drop the partition.

    :param instance: The Dagster instance.
    :param partition_key: The OVS video partition removed.
    :returns: The delete run's id.
    :rtype: str
    """
    run = create_run_for_test(
        instance,
        job_name=OVS_DELETE_JOB_NAME,
        status=DagsterRunStatus.SUCCESS,
        tags={"dagster/partition": partition_key, STALE_CLEANUP_TAG: "true"},
    )
    instance.delete_dynamic_partition(PARTITIONS, partition_key)
    return run.run_id


def test_never_deleted_videos_keep_their_original_run_keys(instance):
    _report_api(instance, {VIDEO: "h1", OTHER_VIDEO: "h2"})

    first = _tick(instance, None)
    second = _tick(instance, first.cursor)

    expected = {
        VIDEO: f"ovs_videos_{VIDEO}_h1",
        OTHER_VIDEO: f"ovs_videos_{OTHER_VIDEO}_h2",
    }
    assert _run_keys(first) == expected
    assert _run_keys(second) == expected


def test_video_readded_with_same_payload_gets_a_new_run_key(instance):
    _report_api(instance, {VIDEO: "h1", OTHER_VIDEO: "h2"})
    before = _tick(instance, None)

    _report_api(instance, {OTHER_VIDEO: "h2"})
    gone = _tick(instance, before.cursor)
    delete_run_id = _stale_delete(instance, VIDEO)

    _report_api(instance, {VIDEO: "h1", OTHER_VIDEO: "h2"})
    readded = _tick(instance, gone.cursor)
    later = _tick(instance, readded.cursor)

    readded_key = _run_keys(readded)[VIDEO]
    assert readded_key == f"ovs_videos_{VIDEO}_h1_{delete_run_id}"
    assert readded_key != _run_keys(before)[VIDEO]
    assert _run_keys(later)[VIDEO] == readded_key
    assert _run_keys(later)[OTHER_VIDEO] == f"ovs_videos_{OTHER_VIDEO}_h2"


def test_second_delete_and_readd_gets_another_run_key(instance):
    _report_api(instance, {VIDEO: "h1"})
    cursor = _tick(instance, None).cursor
    first_delete = _stale_delete(instance, VIDEO)
    first_readd = _tick(instance, cursor)

    second_delete = _stale_delete(instance, VIDEO)
    second_readd = _tick(instance, first_readd.cursor)

    assert _run_keys(first_readd)[VIDEO].endswith(first_delete)
    assert _run_keys(second_readd)[VIDEO].endswith(second_delete)
    assert first_delete != second_delete


def test_partition_removed_without_a_stale_delete_keeps_its_key(instance):
    _report_api(instance, {VIDEO: "h1"})
    cursor = _tick(instance, None).cursor
    instance.delete_dynamic_partition(PARTITIONS, VIDEO)

    readded = _tick(instance, cursor)

    assert _run_keys(readded)[VIDEO] == f"ovs_videos_{VIDEO}_h1"


def test_cursor_drops_videos_that_are_gone(instance):
    _report_api(instance, {VIDEO: "h1", OTHER_VIDEO: "h2"})
    cursor = _tick(instance, None).cursor
    _stale_delete(instance, VIDEO)
    cursor = _tick(instance, cursor).cursor
    assert VIDEO in json.loads(cursor)["generations"]

    _report_api(instance, {OTHER_VIDEO: "h2"})
    _stale_delete(instance, VIDEO)
    cursor = _tick(instance, cursor).cursor

    assert json.loads(cursor)["generations"] == {}
