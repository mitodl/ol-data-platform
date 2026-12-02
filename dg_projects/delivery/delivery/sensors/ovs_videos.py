"""Sensors for managing OVS video partitions and triggering webhook runs."""

import time

from dagster import (
    AddDynamicPartitionsRequest,
    AssetSelection,
    DagsterInstance,
    DagsterRunStatus,
    DefaultSensorStatus,
    DeleteDynamicPartitionsRequest,
    RunRequest,
    RunsFilter,
    SensorResult,
    SkipReason,
    define_asset_job,
    run_status_sensor,
    sensor,
)

from delivery.assets.ovs_videos import video_api_key

OVS_DELETE_JOB_NAME = "ovs_videos_delete_job"
STALE_CLEANUP_TAG = "ovs_videos_stale_cleanup"

ovs_videos_delete_job = define_asset_job(
    name=OVS_DELETE_JOB_NAME,
    description="Send stale OVS video deletion webhook for specific partitions",
    selection=AssetSelection.keys(
        ["ovs_videos", "video_delete_webhook"],
    ),
)


def _last_stale_delete_run_ids(instance: DagsterInstance) -> dict[str, str]:
    """Map each OVS video partition to its newest successful stale-cleanup delete.

    :param instance: The Dagster instance to read runs from.
    :returns: Partition key to the run id of the newest successful
        ovs_videos_delete_job run the stale cleanup sensor launched for it.
    :rtype: dict[str, str]
    """
    runs = instance.get_runs(
        filters=RunsFilter(
            job_name=OVS_DELETE_JOB_NAME,
            statuses=[DagsterRunStatus.SUCCESS],
            tags={STALE_CLEANUP_TAG: "true"},
        ),
    )
    last_delete: dict[str, str] = {}
    # get_runs returns the newest run first, so the first run seen per
    # partition is its latest delete.
    for run in runs:
        # A hand-launched run can carry the stale tag without a partition; skip
        # it rather than fail every discovery tick.
        if partition_key := run.tags.get("dagster/partition"):
            last_delete.setdefault(partition_key, run.run_id)
    return last_delete


def _webhook_run_key(
    partition_key: str, content_hash: str, last_delete_run_id: str | None
) -> str:
    base = f"ovs_videos_{partition_key}_{content_hash}"
    return f"{base}_{last_delete_run_id}" if last_delete_run_id else base


@sensor(
    name="ovs_videos_discovery_sensor",
    description=(
        "Adds new OVS video partitions and triggers webhook runs for new or "
        "content-changed include_in_learn videos."
    ),
    minimum_interval_seconds=600,
    # RUNNING in the learning_resources location at the time of the move to
    # delivery. Instigator state is keyed on (location_name, repository_name,
    # name), so the new location starts with none and would default to STOPPED.
    default_status=DefaultSensorStatus.RUNNING,
    job_name="ovs_videos_webhook_job",
)
def ovs_videos_discovery_sensor(context):
    """Trigger webhook runs for new or content-changed OVS videos."""
    api_materialization = context.instance.get_latest_materialization_event(
        video_api_key
    )

    if not api_materialization:
        return SkipReason("Waiting for initial OVS video_api materialization")

    metadata = api_materialization.asset_materialization.metadata
    hashes_meta = metadata.get("video_content_hashes")
    if not hashes_meta:
        return SkipReason(
            "Waiting for materialization with video_content_hashes metadata"
        )
    video_content_hashes: dict[str, str] = hashes_meta.value or {}

    if not video_content_hashes:
        return SkipReason("No videos returned by OVS API")

    existing_video_partitions = set(
        context.instance.get_dynamic_partitions("ovs_video_ids")
    )
    current_partition_keys = set(video_content_hashes)
    new_partition_keys = sorted(current_partition_keys - existing_video_partitions)

    if new_partition_keys:
        context.log.info(
            "Adding %d new OVS video partitions",
            len(new_partition_keys),
        )

    # One run request per current partition, keyed by content hash. Dagster's
    # run_key dedup means only new or content-changed videos actually launch.
    # That dedup is permanent per sensor, so a video the stale cleanup deleted
    # from Learn and that comes back with an unchanged payload would reuse its
    # old key and never be pushed again. A video with a stale-cleanup delete
    # gets that delete's run id in its key, so each delete allows one new push.
    # Videos never deleted keep their original keys.
    last_delete_run_ids = _last_stale_delete_run_ids(context.instance)
    run_requests = [
        RunRequest(
            partition_key=partition_key,
            run_key=_webhook_run_key(
                partition_key, content_hash, last_delete_run_ids.get(partition_key)
            ),
        )
        for partition_key, content_hash in sorted(video_content_hashes.items())
    ]

    dynamic_partitions_requests = (
        [
            AddDynamicPartitionsRequest(
                partitions_def_name="ovs_video_ids",
                partition_keys=new_partition_keys,
            )
        ]
        if new_partition_keys
        else []
    )

    return SensorResult(
        dynamic_partitions_requests=dynamic_partitions_requests,
        run_requests=run_requests,
    )


@sensor(
    name="ovs_videos_stale_cleanup_sensor",
    description=(
        "Detects stale OVS video partitions (no longer include_in_learn, or "
        "with no HLS source yet) and triggers the deletion webhook workflow."
    ),
    minimum_interval_seconds=3600 * 24,
    # RUNNING in the learning_resources location at the time of the move to
    # delivery. Instigator state is keyed on (location_name, repository_name,
    # name), so the new location starts with none and would default to STOPPED.
    default_status=DefaultSensorStatus.RUNNING,
    job_name="ovs_videos_delete_job",
)
def ovs_videos_stale_cleanup_sensor(context):
    """Trigger delete webhook runs for OVS video partitions no longer in the API."""
    api_materialization = context.instance.get_latest_materialization_event(
        video_api_key
    )

    if not api_materialization:
        return SkipReason("Waiting for initial OVS video_api materialization")

    metadata = api_materialization.asset_materialization.metadata
    api_keys_meta = metadata.get("api_partition_keys")
    if not api_keys_meta:
        return SkipReason(
            "Waiting for materialization with complete api_partition_keys metadata"
        )
    partition_keys = api_keys_meta.value

    if not partition_keys:
        return SkipReason("OVS API returned zero videos; refusing to compute stale set")

    existing_video_partitions = set(
        context.instance.get_dynamic_partitions("ovs_video_ids")
    )
    stale_partition_keys = existing_video_partitions - set(partition_keys)

    if not stale_partition_keys:
        return SkipReason("No stale OVS videos found")

    sorted_stale_partition_keys = sorted(stale_partition_keys)
    sample = sorted_stale_partition_keys[:5]
    context.log.info(
        "Launching OVS stale cleanup runs for %d partitions. First %d keys: %s",
        len(sorted_stale_partition_keys),
        len(sample),
        sample,
    )

    tick_ts = int(time.time())
    run_requests = [
        RunRequest(
            partition_key=partition_key,
            run_key=f"ovs_videos_delete_{partition_key}_{tick_ts}",
            tags={STALE_CLEANUP_TAG: "true"},
        )
        for partition_key in sorted_stale_partition_keys
    ]

    return SensorResult(run_requests=run_requests)


@run_status_sensor(
    name="ovs_videos_delete_partition_cleanup_sensor",
    run_status=DagsterRunStatus.SUCCESS,
    monitored_jobs=[ovs_videos_delete_job],
    minimum_interval_seconds=60,
    # RUNNING in the learning_resources location at the time of the move to
    # delivery. Instigator state is keyed on (location_name, repository_name,
    # name), so the new location starts with none and would default to STOPPED.
    default_status=DefaultSensorStatus.RUNNING,
)
def ovs_videos_delete_partition_cleanup_sensor(context):
    """Remove dynamic partitions after sensor-triggered OVS deletes succeed."""
    if not context.dagster_run.tags.get(STALE_CLEANUP_TAG):
        return SkipReason("Run was not triggered by stale cleanup sensor")

    partition_key = context.dagster_run.tags.get("dagster/partition")
    if not partition_key:
        return SkipReason("Delete workflow run missing partition tag")

    if not context.instance.has_dynamic_partition("ovs_video_ids", partition_key):
        return SkipReason(f"Partition already removed or not found: {partition_key}")

    context.log.info(
        "Removing stale OVS video partition after successful delete run: %s",
        partition_key,
    )

    return SensorResult(
        dynamic_partitions_requests=[
            DeleteDynamicPartitionsRequest(
                partitions_def_name="ovs_video_ids",
                partition_keys=[partition_key],
            )
        ],
    )
