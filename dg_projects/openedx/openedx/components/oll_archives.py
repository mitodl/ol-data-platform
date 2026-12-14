"""Definitions for the Open Learning Library's course archives."""

from typing import Any

from dagster import (
    AssetsDefinition,
    AutomationConditionSensorDefinition,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    Definitions,
    SensorDefinition,
)
from ol_orchestrate.lib.constants import DAGSTER_ENV
from ol_orchestrate.lib.failed_partitions import (
    build_failed_partition_checks,
    failed_partition_check_schedule,
)

from openedx.assets.content_file_exclusions import extract_course_file_exclusions
from openedx.assets.content_files import extract_course_document_text
from openedx.assets.oll import (
    OLL_COURSE_RUN_PARTITIONS,
    OLL_DEPLOYMENT,
    ArchiveDeployment,
    OllCourseArchives,
    oll_course_archive,
    oll_course_xml,
)
from openedx.assets.openedx import extract_courserun_details
from openedx.assets.transcripts import extract_course_transcript_text
from openedx.lib.assets_helper import (
    add_prefix_to_asset_keys,
    late_bind_partition_to_asset,
)
from openedx.sensors.oll import oll_course_archive_sensor

DEPLOYED_ENVIRONMENTS = ("qa", "production")

# The Open edX extraction assets that work from a course export alone. The
# deployments' others need the LMS (course_structure), Studio (course_xml) or
# Learn's webhook, which OLL's archives replace.
EXTRACTION_ASSETS = (
    extract_courserun_details,
    extract_course_document_text,
    extract_course_transcript_text,
    extract_course_file_exclusions,
)


def build_oll_definitions(
    landing_bucket: str, shared_resources: dict[str, Any]
) -> Definitions:
    """Build the OLL course archive assets, sensors, checks and schedule.

    :param landing_bucket: the environment's landing zone, which holds the
        archives under ``open-learning-library/courses/``
    :param shared_resources: the code location's resources (IO managers, tika)
    :rtype: Definitions
    """
    extraction_assets: list[AssetsDefinition] = [
        late_bind_partition_to_asset(
            add_prefix_to_asset_keys(extraction_asset, OLL_DEPLOYMENT),
            OLL_COURSE_RUN_PARTITIONS,
        )
        for extraction_asset in EXTRACTION_ASSETS
    ]
    run_assets = [oll_course_xml, *extraction_assets]
    failed_partition_checks = build_failed_partition_checks(run_assets)
    # The failed-partition inventory runs in production only, as for the
    # deployments. The sensors run by default wherever the landing zone holds
    # the archives (QA has a copy of production's), so nothing has to be
    # switched on by hand.
    production_only = (
        DefaultScheduleStatus.RUNNING
        if DAGSTER_ENV == "production"
        else DefaultScheduleStatus.STOPPED
    )
    deployed_sensor = (
        DefaultSensorStatus.RUNNING
        if DAGSTER_ENV in DEPLOYED_ENVIRONMENTS
        else DefaultSensorStatus.STOPPED
    )
    return Definitions(
        assets=[oll_course_archive, *run_assets],
        asset_checks=failed_partition_checks,
        schedules=[
            failed_partition_check_schedule(
                failed_partition_checks, default_status=production_only
            )
        ],
        sensors=[
            SensorDefinition(
                name=f"{OLL_DEPLOYMENT}_course_archive_sensor",
                description=(
                    "Register every OLL course run with an archive in the landing "
                    "zone and report each archive's version."
                ),
                asset_selection=[oll_course_xml],
                job=None,
                default_status=deployed_sensor,
                minimum_interval_seconds=24 * 60 * 60,
                evaluation_fn=oll_course_archive_sensor,
            ),
            AutomationConditionSensorDefinition(
                f"{OLL_DEPLOYMENT}_openedx_automation_sensor",
                minimum_interval_seconds=300,
                target=run_assets,
                default_status=deployed_sensor,
            ),
        ],
        resources={
            **shared_resources,
            "openedx": ArchiveDeployment(deployment=OLL_DEPLOYMENT),
            "oll_archives": OllCourseArchives(bucket=landing_bucket),
        },
    )
