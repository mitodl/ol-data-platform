from dagster import AssetObservation, SensorEvaluationContext, SensorResult
from dagster._core.definitions.data_version import DATA_VERSION_TAG
from ol_orchestrate.lib.dagster_helpers import contains_invalid_partition_strings

from openedx.assets.oll import (
    OLL_COURSE_ARCHIVE_KEY,
    OLL_COURSE_RUN_PARTITIONS,
    OllCourseArchives,
)


def oll_course_archive_sensor(
    context: SensorEvaluationContext, oll_archives: OllCourseArchives
) -> SensorResult:
    """Register each OLL course run with an archive, and report its archive's version.

    The observation is the whole trigger, as for the Open edX deployments'
    courseware: oll_course_xml's ``upstream_or_code_changes()`` fires on a changed
    version, and an unchanged archive asks for nothing. A run whose archive is
    removed keeps its partition and its last extraction, as Learn keeps its last
    content files.
    """
    archives = []
    for archive in oll_archives.course_archives():
        # As course_run_sensor does for the deployments' runs: Dagster refuses
        # a partition key with these characters.
        if contains_invalid_partition_strings(archive.course_id):
            context.log.warning(
                "Skipping %s: %s is not a valid partition key",
                archive.key,
                archive.course_id,
            )
            continue
        archives.append(archive)
    existing = set(
        OLL_COURSE_RUN_PARTITIONS.get_partition_keys(
            dynamic_partitions_store=context.instance
        )
    )
    new_runs = sorted({archive.course_id for archive in archives} - existing)
    context.log.info(
        "Found %d OLL course archives, %d of them new runs",
        len(archives),
        len(new_runs),
    )
    return SensorResult(
        dynamic_partitions_requests=[
            OLL_COURSE_RUN_PARTITIONS.build_add_request(partition_keys=new_runs)
        ],
        asset_events=[
            AssetObservation(
                asset_key=OLL_COURSE_ARCHIVE_KEY,
                partition=archive.course_id,
                tags={DATA_VERSION_TAG: archive.etag},
                metadata={"archive_key": archive.key},
            )
            for archive in archives
        ],
    )
