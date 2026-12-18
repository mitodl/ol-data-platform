"""Schedules for data_loading ingest pipelines."""

import json

import dagster as dg
from ol_dlt.sources import (
    canvas_content,
    course_xml_blocks,
    edxorg_program_reports,
    ocw_content,
)
from ol_orchestrate.lib.constants import DAGSTER_ENV
from ol_orchestrate.lib.runs import IN_FLIGHT_RUN_STATUSES, no_run_in_flight

from data_loading.defs.ingestion.assets import (
    OCW_CONTENT_RUN_TAGS,
    TRACKING_LOGS_DEPLOYMENTS,
    emeritus_assets,
    ga4_events_assets,
    google_ads_assets,
    hubspot_assets,
    mailgun_assets,
    micromasters_app_assets,
    mitxonline_app_assets,
    qa_first_app_database_assets,
    search_console_assets,
    superset_app_assets,
    tracking_logs_table,
    xpro_app_assets,
    zendesk_assets,
)

oll_ingest_schedule = dg.ScheduleDefinition(
    name="oll_ingest_daily_schedule",
    target=dg.AssetSelection.keys(
        ["ol_warehouse_raw_data", "raw__oll__google_sheets__courses"]
    ),
    cron_schedule="0 3 * * *",
    execution_timezone="Etc/UTC",
)

mitpe_ingest_schedule = dg.ScheduleDefinition(
    name="mitpe_ingest_daily_schedule",
    target=dg.AssetSelection.keys(
        ["ol_warehouse_raw_data", "raw__mitpe__api__courses"]
    ),
    cron_schedule="15 3 * * *",
    execution_timezone="Etc/UTC",
)

mit_climate_ingest_schedule = dg.ScheduleDefinition(
    name="mit_climate_ingest_daily_schedule",
    target=dg.AssetSelection.keys(
        ["ol_warehouse_raw_data", "raw__mit_climate__api__articles"]
    ),
    cron_schedule="30 3 * * *",
    execution_timezone="Etc/UTC",
)

mit_edx_programs_ingest_schedule = dg.ScheduleDefinition(
    name="mit_edx_programs_ingest_daily_schedule",
    target=dg.AssetSelection.keys(
        ["ol_warehouse_raw_data", "raw__edxorg__discovery__api__program"],
        ["ol_warehouse_raw_data", "raw__edxorg__discovery__api__program_course"],
        ["ol_warehouse_raw_data", "raw__edxorg__discovery__api__mitx_course"],
        ["ol_warehouse_raw_data", "raw__edxorg__discovery__api__mitx_course_run"],
    ),
    cron_schedule="45 3 * * *",
    execution_timezone="Etc/UTC",
)

podcast_rss_ingest_schedule = dg.ScheduleDefinition(
    name="podcast_rss_ingest_daily_schedule",
    target=dg.AssetSelection.keys(
        ["ol_warehouse_raw_data", "raw__podcast__rss__channels"],
        ["ol_warehouse_raw_data", "raw__podcast__rss__episodes"],
        ["ol_warehouse_raw_data", "raw__podcast__rss__feed_checks"],
    ),
    cron_schedule="0 4 * * *",
    execution_timezone="Etc/UTC",
)

# The raw__youtube__api__* tables are all materialized by a single @dlt_assets
# run, so schedule the whole youtube source group rather than one table.
youtube_ingest_schedule = dg.ScheduleDefinition(
    name="youtube_ingest_daily_schedule",
    target=dg.AssetSelection.groups("youtube"),
    cron_schedule="15 4 * * *",
    execution_timezone="Etc/UTC",
)

# One @dlt_assets run loads every raw__google_ads__api__* table, so target that
# asset. Daily reports stop at yesterday (UTC); 10:00 UTC is after midnight in
# the accounts' US time zones. Stopped by default; start google_ads_freshness_sensor
# with it. The change history files never change, so they load by hand only.
google_ads_ingest_schedule = dg.ScheduleDefinition(
    name="google_ads_ingest_daily_schedule",
    target=dg.AssetSelection.assets(google_ads_assets),
    cron_schedule="0 10 * * *",
    execution_timezone="Etc/UTC",
    default_status=dg.DefaultScheduleStatus.STOPPED,
    # Fails a hung run instead of the instance's 2-day limit. A backfill saves
    # its cursors per batch, so the next run resumes where this one stopped. A
    # normal run took 3 h 51 min on 2026-11-19, most of it the keyword_daily merge.
    #
    # On-demand nodes only: a run resumed after a spot reclaim starts the lookback
    # merge over. On 2026-12-17 two reclaims used up the 6 hours.
    tags={
        "dagster/max_runtime": str(6 * 60 * 60),
        "dagster-k8s/config": json.dumps(
            {
                "pod_spec_config": {
                    "node_selector": {"karpenter.sh/capacity-type": "on-demand"}
                }
            }
        ),
    },
)

# The GA4 and Search Console exports in mitol01's BigQuery. GA4 writes the
# previous day's table during the morning (US), and the source only reads tables
# old enough that GA4 has stopped changing them. Search Console's export lands
# within two days. Stopped by default: neither export exists until the GA4 link
# and the Search Console bulk export are made by hand (ol-infrastructure's gcp
# stack README), and until then every tick fails on the missing dataset. The
# Search Analytics API backfill has no schedule; it is launched by hand once.
#
# dlt's Iceberg writer holds a whole load in memory. A GA4 load is one day's
# table (~270K events a day in November 2026, more on bot-surge days), and a
# Search Console load is seven days of a table with a row per URL, query,
# country and device. Neither is measured against a real export yet, so both
# take the PostHog schedule's ceiling. A run launched from the UI gets the 8Gi
# default instead, so run the first catch-up through the schedule.
BIGQUERY_EXPORT_RUN_TAGS = {
    "dagster-k8s/config": json.dumps(
        {
            "container_config": {
                "resources": {
                    "requests": {"memory": "2Gi"},
                    "limits": {"memory": "16Gi"},
                }
            }
        }
    ),
}
ga4_events_ingest_schedule = dg.ScheduleDefinition(
    name="ga4_events_ingest_daily_schedule",
    target=dg.AssetSelection.assets(ga4_events_assets),
    cron_schedule="0 14 * * *",
    execution_timezone="Etc/UTC",
    default_status=dg.DefaultScheduleStatus.STOPPED,
    tags=BIGQUERY_EXPORT_RUN_TAGS,
)
search_console_ingest_schedule = dg.ScheduleDefinition(
    name="search_console_ingest_daily_schedule",
    target=dg.AssetSelection.assets(*search_console_assets),
    cron_schedule="30 14 * * *",
    execution_timezone="Etc/UTC",
    default_status=dg.DefaultScheduleStatus.STOPPED,
    tags=BIGQUERY_EXPORT_RUN_TAGS,
)

# Sloan Executive Education, ahead of the lakehouse's non_airbyte_staging_daily
# at 06:00. The API has no QA instance, so QA reads the production one too.
see_ingest_schedule = dg.ScheduleDefinition(
    name="see_ingest_daily_schedule",
    target=dg.AssetSelection.keys(
        ["ol_warehouse_raw_data", "raw__see__api__courses"],
        ["ol_warehouse_raw_data", "raw__see__api__course_offerings"],
    ),
    cron_schedule="25 4 * * *",
    execution_timezone="Etc/UTC",
    default_status=(
        dg.DefaultScheduleStatus.RUNNING
        if DAGSTER_ENV in {"qa", "production"}
        else dg.DefaultScheduleStatus.STOPPED
    ),
)

# The four feeds MIT Learn's news_events app polls (news_events/etl/), ahead of
# the lakehouse's non_airbyte_staging_daily at 06:00. Learn polls every three
# hours, but the integrations models only rebuild daily, so a more frequent load
# would change nothing downstream. RUNNING by default in production, where the
# feeds are public and the same in every environment.
news_events_ingest_schedule = dg.ScheduleDefinition(
    name="news_events_ingest_daily_schedule",
    target=dg.AssetSelection.keys(
        ["ol_warehouse_raw_data", "raw__mitpe__api__news"],
        ["ol_warehouse_raw_data", "raw__mitpe__api__events"],
        ["ol_warehouse_raw_data", "raw__openlearning__api__events"],
        ["ol_warehouse_raw_data", "raw__medium__rss__posts"],
    ),
    cron_schedule="50 4 * * *",
    execution_timezone="Etc/UTC",
    default_status=(
        dg.DefaultScheduleStatus.RUNNING
        if DAGSTER_ENV == "production"
        else dg.DefaultScheduleStatus.STOPPED
    ),
)

# The catalog page text MIT Learn scrapes for its marketing pages, from MIT PE's and
# Sloan's sites and OLL's courses API, ahead of the lakehouse's
# non_airbyte_staging_daily at 06:00. One request per course (about 300 in all), so
# it is apart from the feeds' own schedules: a page that fails to load does not hold
# back the catalog.
catalog_pages_ingest_schedule = dg.ScheduleDefinition(
    name="catalog_pages_ingest_daily_schedule",
    target=dg.AssetSelection.keys(
        ["ol_warehouse_raw_data", "raw__mitpe__web__course_pages"],
        ["ol_warehouse_raw_data", "raw__oll__api__courses"],
        ["ol_warehouse_raw_data", "raw__see__web__course_pages"],
    ),
    cron_schedule="35 4 * * *",
    execution_timezone="Etc/UTC",
    default_status=(
        dg.DefaultScheduleStatus.RUNNING
        if DAGSTER_ENV in {"qa", "production"}
        else dg.DefaultScheduleStatus.STOPPED
    ),
)

keycloak_ingest_schedule = dg.ScheduleDefinition(
    name="keycloak_ingest_daily_schedule",
    # Selected by group rather than by key so adding a table to KEYCLOAK_SPEC
    # does not also require editing this schedule.
    target=dg.AssetSelection.groups("keycloak"),
    cron_schedule="30 4 * * *",
    execution_timezone="Etc/UTC",
)

# Defined only where the assets are (see MITXONLINE_APP_DLT_ENVIRONMENTS): a
# schedule whose selection matches no asset fails the tick, it does not no-op.
mitxonline_app_ingest_schedule = (
    dg.ScheduleDefinition(
        name="mitxonline_app_ingest_schedule",
        # Selected by definition rather than by key so adding a table to
        # MITXONLINE_APP_SPEC does not also require editing this schedule, and
        # not by the "mitxonline" group, which the MITx Online course structure
        # blocks share.
        target=dg.AssetSelection.assets(mitxonline_app_assets),
        # Every six hours, the cadence of the Airbyte connection this replaced.
        # Offset off the hour so it does not start alongside the lakehouse dbt
        # runs. No default_status: it deploys stopped, and the production
        # cutover starts it after the first hand-run load is compared.
        cron_schedule="20 */6 * * *",
        execution_timezone="Etc/UTC",
    )
    if mitxonline_app_assets
    else None
)
# Defined only where the assets are (see XPRO_APP_DLT_ENVIRONMENTS).
xpro_app_ingest_schedule = (
    dg.ScheduleDefinition(
        name="xpro_app_ingest_schedule",
        # Selected by definition, not by the "xpro" group, which the xPro
        # course structure blocks share.
        target=dg.AssetSelection.assets(xpro_app_assets),
        # Every six hours, the cadence of the Airbyte connection this replaced.
        # Offset from the MITx Online load at :20 so the two do not start
        # together. No default_status: it deploys stopped, and the production
        # cutover starts it after the first hand-run load is compared.
        cron_schedule="40 */6 * * *",
        execution_timezone="Etc/UTC",
    )
    if xpro_app_assets
    else None
)
# Defined only where the assets are (see MICROMASTERS_APP_DLT_ENVIRONMENTS).
# Daily, the cadence of the Airbyte connection this replaced, before
# non_airbyte_staging_daily builds the unit's staging at 06:00. RUNNING by
# default in QA, where it loaded as a QA-first unit before the cutover. It
# deploys stopped in production, and the cutover starts it after the first
# hand-run load is compared with the Airbyte archive.
micromasters_app_ingest_schedule = (
    dg.ScheduleDefinition(
        name="micromasters_app_ingest_schedule",
        target=dg.AssetSelection.assets(micromasters_app_assets),
        cron_schedule="25 5 * * *",
        execution_timezone="Etc/UTC",
        default_status=(
            dg.DefaultScheduleStatus.RUNNING
            if DAGSTER_ENV == "qa"
            else dg.DefaultScheduleStatus.STOPPED
        ),
    )
    if micromasters_app_assets
    else None
)
# Defined only where the assets are (see MAILGUN_DLT_ENVIRONMENTS). Daily (every
# 24 hours), the cadence of the deleted Airbyte connection that loaded the unit
# before the dlt cutover.
# No default_status: it deploys stopped, and the production cutover starts it
# after the first hand-run load is compared with the Airbyte archive.
mailgun_ingest_schedule = (
    dg.ScheduleDefinition(
        name="mailgun_ingest_schedule",
        target=dg.AssetSelection.assets(mailgun_assets),
        cron_schedule="40 5 * * *",
        execution_timezone="Etc/UTC",
    )
    if mailgun_assets
    else None
)
# Defined only where the assets are (see EMERITUS_DLT_ENVIRONMENTS). Daily, the
# cadence of the Airbyte connection "Emeritus BigQuery → S3 Data Lake".
# No default_status: it deploys stopped, and is started once the first hand-run
# load matches the Airbyte sync of the same day.
emeritus_ingest_schedule = (
    dg.ScheduleDefinition(
        name="emeritus_ingest_schedule",
        target=dg.AssetSelection.assets(emeritus_assets),
        cron_schedule="20 5 * * *",
        execution_timezone="Etc/UTC",
    )
    if emeritus_assets
    else None
)
# Defined only where the assets are (see HUBSPOT_DLT_ENVIRONMENTS). Daily, the
# cadence the retired Airbyte HubSpot connections ran at.
# No default_status: each deploys stopped, and is started once its portal's
# first hand-run load has succeeded.
HUBSPOT_CRONS = {"mitxonline": "10 6 * * *", "xpro": "40 6 * * *"}
# A daily load is a day's changes, but a load whose dlt state is lost reads the
# whole portal again. xPRO's first load (687,489 contacts) was killed at a 16Gi
# limit before the source dropped unset properties, and passed at 48Gi. With
# one load worker, dlt's Iceberg writer holds one table's load at a time. A run
# launched from the UI gets the 8Gi default, so launch a full reload with these
# tags.
HUBSPOT_RUN_TAGS = {
    "dagster-k8s/config": json.dumps(
        {
            "container_config": {
                "resources": {
                    "requests": {"memory": "2Gi"},
                    "limits": {"memory": "16Gi"},
                },
                "env": [{"name": "LOAD__WORKERS", "value": "1"}],
            }
        }
    ),
}
hubspot_ingest_schedules = [
    dg.ScheduleDefinition(
        name=f"hubspot_{deployment}_ingest_schedule",
        target=dg.AssetSelection.assets(assets),
        cron_schedule=HUBSPOT_CRONS[deployment],
        execution_timezone="Etc/UTC",
        tags=HUBSPOT_RUN_TAGS,
    )
    for deployment, assets in hubspot_assets.items()
]
# Defined only where the assets are (see ZENDESK_DLT_ENVIRONMENTS). Daily, the
# cadence of the Airbyte connection "Zendesk Support → S3 Data Lake" (inventory
# unit zendesk/api, synced every 24 hours), offset from the Mailgun load. It
# deploys stopped, and the production cutover starts it after the first
# hand-run load is compared with the Airbyte archive.
zendesk_ingest_schedule = (
    dg.ScheduleDefinition(
        name="zendesk_ingest_schedule",
        target=dg.AssetSelection.assets(zendesk_assets),
        cron_schedule="50 5 * * *",
        execution_timezone="Etc/UTC",
    )
    if zendesk_assets
    else None
)
# The cadence of each unit's production Airbyte connection (inventory
# sync_interval_hours), offset from the MITx Online (:20) and xPro (:40) loads.
QA_FIRST_APP_DATABASE_CRONS = {
    "mitlearn_app": "10 5 * * *",  # mitlearn/app_postgres, 24h
    "learn_ai_app": "30 */6 * * *",  # learn_ai/app_postgres, 6h
    "ocw_studio_app": "50 */6 * * *",  # ocw/app_postgres, 6h
    "ovs_app": "10 */6 * * *",  # ovs/app_postgres, 6h
    "mitx_edxapp": "15 */12 * * *",  # mitx/mysql, 12h
    "xpro_edxapp": "35 */12 * * *",  # xpro/mysql, 12h (history: 24h)
    "mitxonline_edxapp": "55 */12 * * *",  # mitxonline/mysql, 12h
}
# Defined only where the assets are (QA_FIRST_APP_DATABASE_ENVIRONMENTS), and
# selected by definition so a table added to a spec needs no edit here. RUNNING
# by default in QA, so a newly added unit loads without someone starting its
# schedule by hand; CI stays STOPPED.
qa_first_app_database_schedules = [
    dg.ScheduleDefinition(
        name=f"{name}_ingest_schedule",
        target=dg.AssetSelection.assets(assets),
        cron_schedule=QA_FIRST_APP_DATABASE_CRONS[name],
        execution_timezone="Etc/UTC",
        default_status=(
            dg.DefaultScheduleStatus.RUNNING
            if DAGSTER_ENV == "qa"
            else dg.DefaultScheduleStatus.STOPPED
        ),
    )
    for name, assets in qa_first_app_database_assets.items()
]
# PostHog writes an hour's export object after that hour closes. Across the 168
# objects written 2026-08-28 to 2026-09-03 the lag ran 1.4 to 15.1 minutes,
# median 8.3, so :20 clears the measured maximum. Landing later than that costs
# nothing. An hour that misses its tick entirely is still picked up, because the
# source reads from CURSOR_LOOKBACK behind its cursor rather than trusting the
# high-water mark alone; a window that lands after a later one is not stepped
# over.
POSTHOG_SCHEDULE_NAME = "posthog_events_ingest_hourly_schedule"


# A backlog (the first run, or catching up after the schedule was off) can
# outlast an hour.
no_posthog_run_in_flight = no_run_in_flight(POSTHOG_SCHEDULE_NAME)


# Superset has no read replica, so this reads its primary. 08:15 UTC is 03:15 or
# 04:15 in Cambridge, when nobody is using it. RUNNING by default in production,
# where the usage monitoring reads from. Defined only where the assets are: a
# schedule whose selection matches no asset fails the tick.
SUPERSET_APP_SCHEDULE_NAME = "superset_app_ingest_daily_schedule"
superset_app_ingest_schedule = (
    dg.ScheduleDefinition(
        name=SUPERSET_APP_SCHEDULE_NAME,
        target=dg.AssetSelection.assets(superset_app_assets),
        cron_schedule="15 8 * * *",
        execution_timezone="Etc/UTC",
        # The backfill appends from the saved cursor, so a second run started
        # while one is still loading would append the same rows again.
        should_execute=no_run_in_flight(SUPERSET_APP_SCHEDULE_NAME),
        default_status=(
            dg.DefaultScheduleStatus.RUNNING
            if DAGSTER_ENV == "production"
            else dg.DefaultScheduleStatus.STOPPED
        ),
    )
    if superset_app_assets
    else None
)


posthog_events_ingest_schedule = dg.ScheduleDefinition(
    name=POSTHOG_SCHEDULE_NAME,
    target=dg.AssetSelection.keys(
        ["ol_warehouse_raw_data", "raw__posthog__learn__s3__events"]
    ),
    cron_schedule="20 * * * *",
    execution_timezone="Etc/UTC",
    should_execute=no_posthog_run_in_flight,
    # A single hour is the smallest load, and the largest measured
    # (2026-09-18 23:00, 346 MB compressed) peaked at 7.1 GB through the Iceberg
    # writer, against the 8Gi default. 16Gi covers that hour at twice its size.
    # A full 256 MB budget should peak near 5 GB, extrapolated from the same
    # ~20x ratio rather than measured. The request stays low,
    # as for edxorg_s3_ingest_job, so the pod does not reserve the ceiling.
    # Schedule tags are strings; dagster-k8s parses this one as JSON.
    #
    # max_runtime bounds a run that hangs with its pod still alive, which would
    # otherwise hold should_execute's skip. This tag is the bound for these
    # runs: it overrides the instance's 2-day run_monitoring
    # max_runtime_seconds, which only applies to runs with no tag. Every load
    # commits its own cursor, so a run cut off mid-backlog loses at most one
    # load.
    tags={
        "dagster/max_runtime": str(6 * 60 * 60),
        "dagster-k8s/config": json.dumps(
            {
                "container_config": {
                    "resources": {
                        "requests": {"memory": "2Gi"},
                        "limits": {"memory": "16Gi"},
                    }
                }
            }
        ),
    },
)

# Loads the course XML blocks the edxorg and openedx archive assets land, the
# document and transcript text the openedx location extracts from them, and the
# edxorg and openedx course structure blocks, ahead of the lakehouse's
# non_airbyte_staging_daily at 06:00. The first run walks the whole backlog
# (~63 GB of blocks, ~22 GB of text on 2026-10-01, 10 GB of edxorg structure
# blocks on 2026-10-05, 18 GB of openedx structure blocks on 2026-10-06) a
# budget at a time; later runs read only new course versions.
#
# RUNNING by default in QA and production, unlike the schedules above. A
# schedule without default_status starts STOPPED, which is how the PostHog
# ingest never ran after it shipped. QA reads its own landing zone and leaves
# out the edX.org tables, which are `qa: mirror` and live only in production's
# zone; selecting them failed every QA run on an s3:ListBucket denial.
course_xml_blocks_ingest_schedule = dg.ScheduleDefinition(
    name="course_xml_blocks_ingest_daily_schedule",
    target=dg.AssetSelection.keys(
        *(
            ["ol_warehouse_raw_data", raw_table]
            for raw_table, table in course_xml_blocks.TABLES.items()
            if table.ingested_under(DAGSTER_ENV)
        )
    ),
    cron_schedule="45 4 * * *",
    execution_timezone="Etc/UTC",
    default_status=(
        dg.DefaultScheduleStatus.RUNNING
        if DAGSTER_ENV in {"qa", "production"}
        else dg.DefaultScheduleStatus.STOPPED
    ),
)

# edX.org's learner reports reach the landing zone at about 15:00 UTC (S3
# modification times 14:51 to 15:02 on 2026-10-14 to 2026-10-23), so the day's
# reports are loaded well ahead of the next non_airbyte_staging_daily at 06:00.
# The first runs walk the 4.93 TB backlog, at most 430 GB per run at the
# 200-batch cap (the first run, 2026-10-27, read 385 GB); later runs read one
# day of reports. RUNNING by default in production only: the source always
# reads the production landing zone, and QA (`qa: mirror`) does not define the
# schedule at all.
#
# That first run peaked at 8.06 GB RSS against the 8Gi default limit, with the
# largest batch at 2.05 GiB, so a load peaks near 3.7x its batch. A batch can
# reach the 2 GiB budget plus the unread files in the cursor's second, which
# edxorg_files exempts from the budget (up to 1.06 GiB of reports share one
# second on recent days), so ~3.1 GiB and ~12 GB. 16Gi covers that. The
# request stays low, as for the PostHog schedule above.
edxorg_program_reports_ingest_schedule = dg.ScheduleDefinition(
    name="edxorg_program_reports_ingest_daily_schedule",
    target=dg.AssetSelection.keys(
        ["ol_warehouse_raw_data", edxorg_program_reports.RAW_TABLE]
    ),
    cron_schedule="30 16 * * *",
    execution_timezone="Etc/UTC",
    tags={
        "dagster-k8s/config": json.dumps(
            {
                "container_config": {
                    "resources": {
                        "requests": {"memory": "2Gi"},
                        "limits": {"memory": "16Gi"},
                    }
                }
            }
        ),
    },
    default_status=(
        dg.DefaultScheduleStatus.RUNNING
        if DAGSTER_ENV == "production"
        else dg.DefaultScheduleStatus.STOPPED
    ),
)

# Every 12 hours, the cadence of the Airbyte connections they replace (inventory
# units <deployment>/tracking_logs). A first production run walks at most 200
# batches of 128 MiB gzip, so the backlog takes about two runs for xpro (44.3
# GB) and five each for mitxonline (118.3 GB) and mitx (124.5 GB), and the guard
# keeps a run that outlasts the interval from overlapping the next. The guard
# sees only its own schedule's runs and their retries, not a run launched by
# hand. max_runtime fails a hung run after 11 hours, and run_retries relaunches
# it with the same tags, so a hang that repeats on every attempt holds the
# schedule off until the retries run out.
#
# The deployments start an hour apart so their backlog runs do not all start at
# once. Once drained, each run takes minutes and is done well before the
# lakehouse's non_airbyte_staging_daily at 06:00 UTC.
#
# A batch should peak near 4.3 GB at the worst gzip ratio measured (see
# tracking_logs.BUDGET_BYTES), and the run also holds its listing (474 MB for
# the whole mitx bucket). The other two batched loads each passed 7 GB against
# the 8Gi default, so these take their 16Gi limit. The request stays low, as
# for those schedules.
#
# RUNNING in production and QA, which reads each deployment's QA bucket (xpro's
# held 51,857 files, 0.9 GB on 2026-10-28). Stopped elsewhere, where the source
# would read production.
TRACKING_LOGS_START_HOUR = {"xpro": 0, "mitxonline": 1, "mitx": 2}


def tracking_logs_ingest_schedule(deployment: str) -> dg.ScheduleDefinition:
    """Build the 12-hourly schedule that loads one deployment's tracking log."""
    name = f"{deployment}_tracking_logs_ingest_schedule"
    return dg.ScheduleDefinition(
        name=name,
        target=dg.AssetSelection.keys(
            ["ol_warehouse_raw_data", tracking_logs_table(deployment)]
        ),
        cron_schedule=f"50 {TRACKING_LOGS_START_HOUR[deployment]}-23/12 * * *",
        execution_timezone="Etc/UTC",
        should_execute=no_run_in_flight(name),
        tags={
            "dagster/max_runtime": str(11 * 60 * 60),
            "dagster-k8s/config": json.dumps(
                {
                    "container_config": {
                        "resources": {
                            "requests": {"memory": "2Gi"},
                            "limits": {"memory": "16Gi"},
                        }
                    }
                }
            ),
        },
        default_status=(
            dg.DefaultScheduleStatus.RUNNING
            if DAGSTER_ENV in {"qa", "production"}
            else dg.DefaultScheduleStatus.STOPPED
        ),
    )


tracking_logs_ingest_schedules = {
    deployment: tracking_logs_ingest_schedule(deployment)
    for deployment in TRACKING_LOGS_DEPLOYMENTS
}

OCW_CONTENT_SCHEDULE_NAME = "ocw_content_ingest_daily_schedule"
# Defined in ocw_content_sensor, named here so the schedule can wait for its runs.
OCW_CONTENT_SENSOR_NAME = "ocw_content_publish_sensor"


def ocw_content_run_in_flight(instance: dg.DagsterInstance) -> bool:
    """Tell whether a sweep or a course load has not finished.

    A run started by hand is seen, and queued behind the others, only if it is
    launched with ``OCW_CONTENT_RUN_TAGS``. The schedule's own name is checked
    too because a sweep started before that tag existed carries only it, and
    the first sweep can outlast a day.
    """
    return any(
        instance.get_run_records(
            dg.RunsFilter(tags=tags, statuses=list(IN_FLIGHT_RUN_STATUSES)),
            limit=1,
        )
        for tags in (
            OCW_CONTENT_RUN_TAGS,
            {"dagster/schedule_name": OCW_CONTENT_SCHEDULE_NAME},
        )
    )


def ocw_content_sweep_due(context: dg.ScheduleEvaluationContext) -> bool:
    """Start the day's sweep at the first tick no OCW content load is running.

    The first sweep reads every course and can outlast a day, and a scoped load
    from ocw_content_publish_sensor can be running when the 04:35 tick fires.
    Either way the tick waits (see ``ocw_content_run_in_flight``), and the
    hourly ticks after it start the sweep once nothing is running, unless one
    already started that day.
    """
    if ocw_content_run_in_flight(context.instance):
        return False
    tick = context.scheduled_execution_time
    if tick is None:
        msg = "The OCW content schedule was evaluated without a tick time."
        raise ValueError(msg)
    return not context.instance.get_run_records(
        dg.RunsFilter(
            tags={"dagster/schedule_name": OCW_CONTENT_SCHEDULE_NAME},
            created_after=tick.replace(hour=0, minute=0, second=0, microsecond=0),
        ),
        limit=1,
    )


# OCW course pages and resource text for MIT Learn's ContentFiles, ahead of the
# lakehouse's non_airbyte_staging_daily at 06:00. One sweep a day, at the first
# hourly tick from 04:35 that nothing else is loading (see
# ocw_content_sweep_due), so it can start as late as 09:35. RUNNING by default in
# production only: the source always reads the production OCW bucket, and every
# changed course costs Tika calls.
ocw_content_ingest_schedule = dg.ScheduleDefinition(
    name=OCW_CONTENT_SCHEDULE_NAME,
    target=dg.AssetSelection.keys(["ol_warehouse_raw_data", ocw_content.RAW_TABLE]),
    cron_schedule="35 4-9 * * *",
    execution_timezone="Etc/UTC",
    should_execute=ocw_content_sweep_due,
    tags=OCW_CONTENT_RUN_TAGS,
    default_status=(
        dg.DefaultScheduleStatus.RUNNING
        if DAGSTER_ENV == "production"
        else dg.DefaultScheduleStatus.STOPPED
    ),
)

# Canvas course files and text for MIT Learn's ContentFiles. The 00:00 export of
# every course has landed by now, and the lakehouse's non_airbyte_staging_daily
# follows at 06:00. A course that did not change costs its zip directory and
# its pages and assignment settings, read to find what is published. RUNNING by
# default in production only, like the Canvas exports it reads. The first load,
# which sent every published file through Tika, ran by hand on 2026-11-09.
canvas_content_ingest_schedule = dg.ScheduleDefinition(
    name="canvas_content_ingest_daily_schedule",
    target=dg.AssetSelection.keys(["ol_warehouse_raw_data", canvas_content.RAW_TABLE]),
    cron_schedule="5 5 * * *",
    execution_timezone="Etc/UTC",
    default_status=(
        dg.DefaultScheduleStatus.RUNNING
        if DAGSTER_ENV == "production"
        else dg.DefaultScheduleStatus.STOPPED
    ),
)

defs = dg.Definitions(
    schedules=[
        oll_ingest_schedule,
        mitpe_ingest_schedule,
        mit_climate_ingest_schedule,
        mit_edx_programs_ingest_schedule,
        podcast_rss_ingest_schedule,
        youtube_ingest_schedule,
        google_ads_ingest_schedule,
        ga4_events_ingest_schedule,
        search_console_ingest_schedule,
        see_ingest_schedule,
        news_events_ingest_schedule,
        catalog_pages_ingest_schedule,
        keycloak_ingest_schedule,
        *([superset_app_ingest_schedule] if superset_app_ingest_schedule else []),
        *([mitxonline_app_ingest_schedule] if mitxonline_app_ingest_schedule else []),
        *([xpro_app_ingest_schedule] if xpro_app_ingest_schedule else []),
        *(
            [micromasters_app_ingest_schedule]
            if micromasters_app_ingest_schedule
            else []
        ),
        *([mailgun_ingest_schedule] if mailgun_ingest_schedule else []),
        *([emeritus_ingest_schedule] if emeritus_ingest_schedule else []),
        *hubspot_ingest_schedules,
        *([zendesk_ingest_schedule] if zendesk_ingest_schedule else []),
        *qa_first_app_database_schedules,
        # posthog/s3 and canvas/s3 are `qa: omit` and edxorg/program_reports
        # is `qa: mirror`, and all three read production's landing zone, which
        # QA cannot list. Leaving them out of QA, rather than relying on their
        # STOPPED default, stops a tick someone started by hand: the PostHog
        # one failed every hour.
        *(
            [
                posthog_events_ingest_schedule,
                edxorg_program_reports_ingest_schedule,
                canvas_content_ingest_schedule,
            ]
            if DAGSTER_ENV != "qa"
            else []
        ),
        course_xml_blocks_ingest_schedule,
        *tracking_logs_ingest_schedules.values(),
        ocw_content_ingest_schedule,
    ],
)
