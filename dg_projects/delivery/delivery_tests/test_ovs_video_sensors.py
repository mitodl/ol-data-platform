"""The OVS discovery sensor's run keys across a stale delete and a re-add."""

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


def _run_keys(instance: DagsterInstance) -> dict[str, str]:
    """Evaluate the sensor once, apply its partition adds as the daemon does.

    :param instance: The Dagster instance the sensor reads.
    :returns: Run key per partition key.
    :rtype: dict[str, str]
    """
    result = ovs_videos_discovery_sensor(build_sensor_context(instance=instance))
    assert isinstance(result, SensorResult)
    for request in result.dynamic_partitions_requests or []:
        instance.add_dynamic_partitions(PARTITIONS, list(request.partition_keys))
    return {
        str(request.partition_key): str(request.run_key)
        for request in result.run_requests or []
    }


def _stale_delete(
    instance: DagsterInstance,
    partition_key: str,
    *,
    remove_partition: bool = True,
    tagged: bool = True,
    status: DagsterRunStatus = DagsterRunStatus.SUCCESS,
) -> str:
    """Record a delete run, and drop the partition as cleanup does.

    :param instance: The Dagster instance.
    :param partition_key: The OVS video partition deleted.
    :param remove_partition: Whether the partition cleanup sensor removed it.
    :param tagged: Whether the stale cleanup sensor launched the run.
    :param status: How the delete run ended.
    :returns: The delete run's id.
    :rtype: str
    """
    tags = {"dagster/partition": partition_key}
    if tagged:
        tags[STALE_CLEANUP_TAG] = "true"
    run = create_run_for_test(
        instance,
        job_name=OVS_DELETE_JOB_NAME,
        status=status,
        tags=tags,
    )
    if remove_partition:
        instance.delete_dynamic_partition(PARTITIONS, partition_key)
    return run.run_id


def test_never_deleted_videos_keep_their_original_run_keys(instance):
    _report_api(instance, {VIDEO: "h1", OTHER_VIDEO: "h2"})

    expected = {
        VIDEO: f"ovs_videos_{VIDEO}_h1",
        OTHER_VIDEO: f"ovs_videos_{OTHER_VIDEO}_h2",
    }
    assert _run_keys(instance) == expected
    assert _run_keys(instance) == expected


def test_video_readded_with_same_payload_gets_a_new_run_key(instance):
    _report_api(instance, {VIDEO: "h1", OTHER_VIDEO: "h2"})
    before = _run_keys(instance)

    _report_api(instance, {OTHER_VIDEO: "h2"})
    _run_keys(instance)
    delete_run_id = _stale_delete(instance, VIDEO)

    _report_api(instance, {VIDEO: "h1", OTHER_VIDEO: "h2"})
    readded = _run_keys(instance)
    later = _run_keys(instance)

    assert readded[VIDEO] == f"ovs_videos_{VIDEO}_h1_{delete_run_id}"
    assert readded[VIDEO] != before[VIDEO]
    assert later[VIDEO] == readded[VIDEO]
    assert later[OTHER_VIDEO] == f"ovs_videos_{OTHER_VIDEO}_h2"


def test_second_delete_and_readd_gets_another_run_key(instance):
    _report_api(instance, {VIDEO: "h1"})
    _run_keys(instance)
    first_delete = _stale_delete(instance, VIDEO)
    first_readd = _run_keys(instance)

    second_delete = _stale_delete(instance, VIDEO)
    second_readd = _run_keys(instance)

    assert first_delete != second_delete
    assert first_readd[VIDEO] == f"ovs_videos_{VIDEO}_h1_{first_delete}"
    assert second_readd[VIDEO] == f"ovs_videos_{VIDEO}_h1_{second_delete}"


def test_video_deleted_while_its_partition_stayed_gets_a_new_run_key(instance):
    # Covers a video re-added before this fix deployed (its partition already
    # exists again) and a delete whose partition cleanup never ran.
    _report_api(instance, {VIDEO: "h1"})
    _run_keys(instance)
    delete_run_id = _stale_delete(instance, VIDEO, remove_partition=False)

    assert _run_keys(instance)[VIDEO] == f"ovs_videos_{VIDEO}_h1_{delete_run_id}"


def test_stale_tagged_run_without_a_partition_is_ignored(instance):
    _report_api(instance, {VIDEO: "h1"})
    _run_keys(instance)
    create_run_for_test(
        instance,
        job_name=OVS_DELETE_JOB_NAME,
        status=DagsterRunStatus.SUCCESS,
        tags={STALE_CLEANUP_TAG: "true"},
    )

    assert _run_keys(instance)[VIDEO] == f"ovs_videos_{VIDEO}_h1"


def test_delete_not_launched_by_the_stale_cleanup_keeps_the_key(instance):
    _report_api(instance, {VIDEO: "h1"})
    _run_keys(instance)
    _stale_delete(instance, VIDEO, tagged=False)

    assert _run_keys(instance)[VIDEO] == f"ovs_videos_{VIDEO}_h1"


def test_failed_stale_delete_keeps_the_key(instance):
    # A failed delete leaves the video in Learn, so no re-push is owed.
    _report_api(instance, {VIDEO: "h1"})
    _run_keys(instance)
    _stale_delete(
        instance, VIDEO, remove_partition=False, status=DagsterRunStatus.FAILURE
    )

    assert _run_keys(instance)[VIDEO] == f"ovs_videos_{VIDEO}_h1"
