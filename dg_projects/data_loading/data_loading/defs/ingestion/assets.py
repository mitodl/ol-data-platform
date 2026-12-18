"""@dlt_assets wrappers that expose ol_dlt pipelines as Dagster assets.

Six simple sources are wrapped uniformly via ``build_ingest_assets``. edxorg_s3
keeps custom asset-building because it adds upstream deps and materializes each
table as its OWN ``@dlt_assets`` op (see the edxorg_s3 section below) so tables
of wildly different sizes can load concurrently instead of one giant table
blocking the rest of the run behind it.
"""

import logging
import time
from collections.abc import Callable, Generator, Iterable, Iterator
from contextlib import contextmanager
from functools import partial
from typing import Any

from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetMaterialization,
    AssetRecordsFilter,
    AssetsDefinition,
    BackfillPolicy,
    DagsterEventType,
    DataVersion,
    Definitions,
    DynamicPartitionsDefinition,
    MaterializeResult,
)
from dagster._core.definitions.data_version import DATA_VERSION_TAG
from dagster_dlt import DagsterDltResource, dlt_assets
from dagster_dlt.translator import DltResourceTranslatorData
from ol_dlt.sources import (
    canvas_content,
    course_xml_blocks,
    edxapp,
    edxorg_program_reports,
    edxorg_s3,
    emeritus,
    ga4_api,
    ga4_events,
    google_ads,
    hubspot,
    keycloak,
    learn_ai_app,
    mailgun,
    medium,
    micromasters_app,
    mit_climate,
    mit_edx_programs,
    mitlearn_app,
    mitpe,
    mitxonline_app,
    ocw_content,
    ocw_studio_app,
    oll,
    openlearning,
    ovs_app,
    podcast_rss,
    posthog_events,
    search_console,
    search_console_api,
    see,
    superset_app,
    tracking_logs,
    xpro_app,
    youtube,
    zendesk,
)
from ol_dlt.sources.google_ads import history as google_ads_history
from ol_orchestrate.lib.constants import DAGSTER_ENV, EDXORG_DB_TABLES
from ol_orchestrate.lib.failures import with_failure_hooks

from data_loading.defs.ingestion.translators import (
    EdxorgDltTranslator,
    RawDataDltTranslator,
)

# A run tagged ol/dlt_refresh=<loader name> (e.g. podcast_rss_ingest) drops the
# tables that loader loads in the run, with their dlt schema and state, before
# loading them again. That's how a table changes its primary key: dlt keeps the
# old key columns' hints in its stored schema, so the next load fails on them.
# Raw history should have run on the table first, since the drop loses the rows
# the source no longer returns. The tag names the loader, and the run may select
# nothing but that loader's assets: each step checks the whole run before it
# drops anything, so a mixed run fails in every tagged step whatever order the
# steps run in. Only build_ingest_assets loaders read the tag.
DLT_REFRESH_TAG = "ol/dlt_refresh"


def dlt_refresh(context: AssetExecutionContext, loader: str) -> dict[str, str]:
    """Return the ``refresh`` argument a run's tag asks dlt for, if any.

    :param loader: The name of the loader running in this step.
    :raises ValueError: The tag names a different loader, or the run selects
        assets outside this loader.
    """
    value = context.run.tags.get(DLT_REFRESH_TAG)
    if value is None:
        return {}
    if value != loader:
        msg = f"{DLT_REFRESH_TAG}={value!r} names another loader, not {loader!r}"
        raise ValueError(msg)
    others = (
        set(context.job_def.asset_layer.executable_asset_keys) - context.assets_def.keys
    )
    if others:
        names = sorted(key.to_user_string() for key in others)
        msg = f"{DLT_REFRESH_TAG}={value!r} run also selects {names}"
        raise ValueError(msg)
    context.log.warning(
        "%s=%s: dropping this run's tables first", DLT_REFRESH_TAG, value
    )
    return {"refresh": "drop_resources"}


def build_ingest_assets(
    *,
    name: str,
    source: object,
    pipeline: object,
    translator: RawDataDltTranslator | None = None,
) -> AssetsDefinition:
    """Wrap an ol_dlt source/pipeline as a single @dlt_assets definition."""

    @dlt_assets(
        dlt_source=source,
        dlt_pipeline=pipeline,
        name=name,
        # group_name is set per-asset by the translator (scoped by source system).
        dagster_dlt_translator=translator or RawDataDltTranslator(),
    )
    def _assets(
        context: AssetExecutionContext, dlt: DagsterDltResource
    ) -> Iterable[Any]:
        yield from dlt.run(
            context=context, dlt_source=source, **dlt_refresh(context, name)
        )

    return _assets


oll_assets = build_ingest_assets(
    name="oll_ingest", source=oll.build_source(), pipeline=oll.oll_pipeline
)
mitpe_assets = build_ingest_assets(
    name="mitpe_ingest", source=mitpe.build_source(), pipeline=mitpe.mitpe_pipeline
)
mit_climate_assets = build_ingest_assets(
    name="mit_climate_ingest",
    source=mit_climate.build_source(),
    pipeline=mit_climate.mit_climate_pipeline,
)
mit_edx_programs_assets = build_ingest_assets(
    name="mit_edx_programs_ingest",
    source=mit_edx_programs.build_source(),
    pipeline=mit_edx_programs.mit_edx_programs_pipeline,
)
# ad_opt_v2's change history files, copied once into the landing zone. Loaded by
# hand only: each load replaces both tables.
google_ads_history_assets = build_ingest_assets(
    name="google_ads_history_ingest",
    source=google_ads_history.build_source(),
    pipeline=google_ads_history.google_ads_history_pipeline,
)
podcast_rss_assets = build_ingest_assets(
    name="podcast_rss_ingest",
    source=podcast_rss.build_source(),
    pipeline=podcast_rss.podcast_rss_pipeline,
)


# --- google_ads: other tables, then the backfill, then the lookback ---------
#
# Change events and snapshots load first, so a long backfill cannot hold change
# events past the API's 30-day retention. The backfill runs through
# load_in_batches: each batch is its own load that saves the account cursors, so
# a killed pod resumes after the last finished batch. The lookback re-pull runs
# only once the backfill is drained, so it never loads a backlog in one merge.

_GOOGLE_ADS_DAILY_TABLES = (
    "raw__google_ads__api__keyword_daily",
    "raw__google_ads__api__keyword_conversions_daily",
    "raw__google_ads__api__campaign_daily",
    "raw__google_ads__api__landing_page_daily",
)
_GOOGLE_ADS_SOURCE = google_ads.build_source()
_GOOGLE_ADS_TRANSLATOR = RawDataDltTranslator()
_GOOGLE_ADS_KEYS = {
    name: _GOOGLE_ADS_TRANSLATOR.get_asset_spec(
        DltResourceTranslatorData(
            resource=resource, pipeline=google_ads.google_ads_pipeline
        )
    ).key
    for name, resource in _GOOGLE_ADS_SOURCE.selected_resources.items()
}
_GOOGLE_ADS_OTHER_TABLES = tuple(
    name for name in _GOOGLE_ADS_KEYS if name not in _GOOGLE_ADS_DAILY_TABLES
)


@contextmanager
def _source_logs_in_run_log(
    context: AssetExecutionContext,
) -> Generator[None, None, None]:
    class Handler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            context.log.log(record.levelno, self.format(record))

    source_log = logging.getLogger(google_ads.__name__)
    handler, level = Handler(logging.INFO), source_log.level
    source_log.addHandler(handler)
    source_log.setLevel(logging.INFO)
    try:
        yield
    finally:
        source_log.removeHandler(handler)
        source_log.setLevel(level)


@dlt_assets(
    dlt_source=_GOOGLE_ADS_SOURCE,
    dlt_pipeline=google_ads.google_ads_pipeline,
    name="google_ads_ingest",
    dagster_dlt_translator=_GOOGLE_ADS_TRANSLATOR,
)
def google_ads_assets(
    context: AssetExecutionContext, dlt: DagsterDltResource
) -> Iterable[Any]:
    """Load every Google Ads table in the order the section comment describes."""
    pipeline = google_ads.google_ads_pipeline
    selected = {
        name
        for name, key in _GOOGLE_ADS_KEYS.items()
        if not context.is_subset or key in context.selected_asset_keys
    }
    other = [name for name in _GOOGLE_ADS_OTHER_TABLES if name in selected]
    daily = [name for name in _GOOGLE_ADS_DAILY_TABLES if name in selected]
    with _source_logs_in_run_log(context):
        if other:
            yield from dlt.run(
                context=context,
                dlt_source=google_ads.build_source().with_resources(*other),
            )
        if not daily:
            return
        backfill, batches, fetches = load_in_batches(
            context=context,
            dlt=dlt,
            build_source=lambda: google_ads.build_source(
                backfill_windows=google_ads.BACKFILL_WINDOWS
            ).with_resources(*daily),
            pipeline=pipeline,
            resource_name=google_ads.FETCH_LOG_TABLE,
        )
        context.log.info(
            "Backfill: %s window fetches across %s tables in %s batches",
            fetches,
            len(daily),
            batches,
        )
        if _normalized_row_count(pipeline, google_ads.FETCH_LOG_TABLE):
            context.log.warning("Backfill not drained; the lookback waits a run.")
            yield from backfill
            return
        # The merge writes silently, and it is most of a daily run.
        context.log.info(
            "Lookback: re-pulling %s days (%s for conversions) before each "
            "account's cursor for %s tables and merging them",
            google_ads.METRICS_LOOKBACK_DAYS,
            google_ads.DEFAULT_LOOKBACK_DAYS,
            len(daily),
        )
        started = time.monotonic()
        try:
            lookback = list(
                dlt.run(
                    context=context,
                    dlt_source=google_ads.build_source().with_resources(*daily),
                    loader_file_format="parquet",
                )
            )
        finally:
            context.log.info(
                "Lookback re-pull and merge took %.0fs", time.monotonic() - started
            )
        yield from lookback


keycloak_assets = build_ingest_assets(
    name="keycloak_ingest",
    source=keycloak.build_source(),
    pipeline=keycloak.keycloak_pipeline,
)
# Environments that read their own Superset's metadata database. The source
# reads SUPERSET_APP_DB_HOST when the code location loads, and a deployed profile
# raises without it, so ol-infrastructure sets the host (the Dagster stack's
# data_loading_superset_stack) before an image with this source deploys. `dev` is
# absent because local-dev runs no Superset.
SUPERSET_APP_DLT_ENVIRONMENTS = frozenset({"ci", "qa", "production"})

superset_app_assets = (
    build_ingest_assets(
        name="superset_app_ingest",
        source=superset_app.build_source(),
        pipeline=superset_app.superset_app_pipeline,
    )
    if DAGSTER_ENV in SUPERSET_APP_DLT_ENVIRONMENTS
    else None
)
# Environments where dlt owns the MITx Online app-database load: all of them
# since the production cutover (INGESTION_INVENTORY_SPEC.md "10.5 The per-unit
# cutover recipe"). Production joined only after the Airbyte connection "MITx
# Online Production App DB → S3 Data Lake" was paused and the lakehouse pods
# restarted. Lakehouse builds an asset for every active connection whose
# name ends in "S3 Data Lake", keyed exactly as these dlt assets are, so while
# the connection was active the two would have claimed one asset key and written
# one Iceberg table.
#
# Production reads the MITx Online RDS read replica: ol-infrastructure's Dagster
# stack sets MITXONLINE_APP_DB_HOST to the app stack's rds_replica_host there.
MITXONLINE_APP_DLT_ENVIRONMENTS = frozenset({"dev", "ci", "qa", "production"})

mitxonline_app_assets = (
    build_ingest_assets(
        name="mitxonline_app_ingest",
        source=mitxonline_app.build_source(),
        pipeline=mitxonline_app.mitxonline_app_pipeline,
    )
    if DAGSTER_ENV in MITXONLINE_APP_DLT_ENVIRONMENTS
    else None
)
# Environments where dlt owns the xPro app-database load: all of them since the
# production cutover, which joined only after the Airbyte connection "xPro
# Production App DB → S3 Data Lake" was paused and the lakehouse pods restarted,
# for the reason MITXONLINE_APP_DLT_ENVIRONMENTS gives.
#
# Production reads the xPro RDS read replica: ol-infrastructure's Dagster stack
# sets XPRO_APP_DB_HOST to the app stack's rds_replica_host there.
XPRO_APP_DLT_ENVIRONMENTS = frozenset({"dev", "ci", "qa", "production"})

xpro_app_assets = (
    build_ingest_assets(
        name="xpro_app_ingest",
        source=xpro_app.build_source(),
        pipeline=xpro_app.xpro_app_pipeline,
    )
    if DAGSTER_ENV in XPRO_APP_DLT_ENVIRONMENTS
    else None
)
# Environments where dlt owns the MicroMasters app-database load. Production
# joined at the cutover, after the Airbyte connection "MicroMasters Production
# App DB → S3 Data Lake" was paused and the lakehouse pods restarted, for the
# reason MITXONLINE_APP_DLT_ENVIRONMENTS gives. `dev` is absent for the reason
# QA_FIRST_APP_DATABASES gives: the unit is `strategies.local: fixture`.
#
# Production reads the MicroMasters RDS read replica: ol-infrastructure's
# Dagster stack sets MICROMASTERS_APP_DB_HOST to the app stack's
# rds_replica_host there.
MICROMASTERS_APP_DLT_ENVIRONMENTS = frozenset({"ci", "qa", "production"})

micromasters_app_assets = (
    build_ingest_assets(
        name="micromasters_app_ingest",
        source=micromasters_app.build_source(),
        pipeline=micromasters_app.micromasters_app_pipeline,
    )
    if DAGSTER_ENV in MICROMASTERS_APP_DLT_ENVIRONMENTS
    else None
)
# App databases whose dlt source loads QA (and CI) ahead of the unit's
# production cutover, so that QA raw holds data from the QA application (RFC
# 12711). Production is absent for the reason MITXONLINE_APP_DLT_ENVIRONMENTS
# gives: the unit's Airbyte connection still loads production under the same
# asset keys. In QA the lakehouse location holds only non-materializable dbt
# source nodes for these keys (QA Dagster GraphQL, 2026-11-10), so nothing
# collides there.
#
# `dev` is absent because these units are `strategies.local: fixture`: the
# local lake gets their raw tables from fixtures with the production loader's
# columns, and a dlt load there would leave staging ordering by a column the
# table lacks. A unit joins `dev` when it gains a local-dev app to read.
#
# Each source reads ``<NAME>_DB_HOST`` when the code location loads, and a
# deployed profile raises without it, so ol-infrastructure has to set the host
# before an image with the source deploys. Keyed by pipeline name, which is
# also that variable's prefix. A unit leaves this table in the change that
# disables its Airbyte connection and flips it to `loader: dlt`.
QA_FIRST_APP_DATABASE_ENVIRONMENTS = frozenset({"ci", "qa"})
QA_FIRST_APP_DATABASES: dict[str, tuple[Callable[[], Any], Any]] = {
    "mitlearn_app": (mitlearn_app.build_source, mitlearn_app.mitlearn_app_pipeline),
    "learn_ai_app": (learn_ai_app.build_source, learn_ai_app.learn_ai_app_pipeline),
    "ocw_studio_app": (
        ocw_studio_app.build_source,
        ocw_studio_app.ocw_studio_app_pipeline,
    ),
    "ovs_app": (ovs_app.build_source, ovs_app.ovs_app_pipeline),
    **{
        spec.name: (
            edxapp.source_builder(deployment),
            edxapp.EDXAPP_PIPELINES[deployment],
        )
        for deployment, spec in edxapp.EDXAPP_SPECS.items()
    },
}

qa_first_app_database_assets: dict[str, AssetsDefinition] = (
    {
        name: build_ingest_assets(
            name=f"{name}_ingest", source=build_source(), pipeline=pipeline
        )
        for name, (build_source, pipeline) in QA_FIRST_APP_DATABASES.items()
    }
    if DAGSTER_ENV in QA_FIRST_APP_DATABASE_ENVIRONMENTS
    else {}
)
# Environments where dlt loads the Mailgun account (inventory unit mailgun/api).
# Production joined at the cutover, after the Airbyte connection "Mailgun → S3
# Data Lake" was archived and deleted. QA is absent because the unit is
# `qa: omit`, and `dev` because it is `strategies.local: fixture`.
MAILGUN_DLT_ENVIRONMENTS = frozenset({"ci", "production"})

mailgun_assets = (
    build_ingest_assets(
        name="mailgun_ingest",
        source=mailgun.build_source(),
        pipeline=mailgun.mailgun_pipeline,
    )
    if DAGSTER_ENV in MAILGUN_DLT_ENVIRONMENTS
    else None
)
# Environments where dlt loads the HubSpot portals (inventory units
# mitxonline/hubspot and xpro/hubspot). Production reads each portal's private
# app token from Vault (secret-data/pipelines/hubspot, written by
# ol-infrastructure's dagster stack). The dlt tables have names of their own, so
# unlike Mailgun nothing here collides with the Airbyte connections' assets, and
# the Airbyte tables that hold rows stay frozen as the archive (retired.yml).
# QA is absent because both units are `qa: omit`, and `dev` because they are
# `strategies.local: fixture`.
HUBSPOT_DLT_ENVIRONMENTS = frozenset({"ci", "production"})

hubspot_assets = (
    {
        deployment: build_ingest_assets(
            name=f"hubspot_{deployment}_ingest",
            source=hubspot.build_source(deployment),
            pipeline=pipeline,
        )
        for deployment, pipeline in hubspot.HUBSPOT_PIPELINES.items()
    }
    if DAGSTER_ENV in HUBSPOT_DLT_ENVIRONMENTS
    else {}
)
# Environments where dlt loads Zendesk Support (inventory unit zendesk/api).
# Production since its cutover from the Airbyte connection "Zendesk Support → S3
# Data Lake", which is paused. QA mirrors production (`qa: mirror`), and `dev` is
# `strategies.local: fixture`.
ZENDESK_DLT_ENVIRONMENTS = frozenset({"ci", "production"})

zendesk_assets = (
    build_ingest_assets(
        name="zendesk_ingest",
        source=zendesk.build_source(),
        pipeline=zendesk.zendesk_pipeline,
    )
    if DAGSTER_ENV in ZENDESK_DLT_ENVIRONMENTS
    else None
)
# Environments where dlt loads Emeritus' enrollments (inventory unit
# emeritus/bigquery). Production waits for the partner's service account key in
# Vault (secret-data/pipelines/emeritus). The dlt table has a name of its own,
# so once the key is there production can load it beside the Airbyte connection.
# QA mirrors production (`qa: mirror`), and `dev` is `strategies.local: fixture`.
EMERITUS_DLT_ENVIRONMENTS = frozenset({"ci"})

emeritus_assets = (
    build_ingest_assets(
        name="emeritus_ingest",
        source=emeritus.build_source(),
        pipeline=emeritus.emeritus_pipeline,
    )
    if DAGSTER_ENV in EMERITUS_DLT_ENVIRONMENTS
    else None
)
see_assets = build_ingest_assets(
    name="see_ingest", source=see.build_source(), pipeline=see.see_pipeline
)
openlearning_assets = build_ingest_assets(
    name="openlearning_ingest",
    source=openlearning.build_source(),
    pipeline=openlearning.openlearning_pipeline,
)
medium_assets = build_ingest_assets(
    name="medium_ingest",
    source=medium.build_source(),
    pipeline=medium.medium_pipeline,
)
youtube_assets = build_ingest_assets(
    name="youtube_ingest",
    source=youtube.build_source(),
    pipeline=youtube.youtube_pipeline,
)


# --- edxorg_s3: custom upstream deps + one op per table ---------------------

# Bounds how many tables load concurrently. Dagster's K8sRunLauncher gives each
# RUN its own pod (not each step); with no executor_def override, steps within
# that pod run via the default multiprocess executor -- genuinely separate OS
# processes (safe: dlt's non-thread-safe injectable-context dict is
# process-local, never shared across them), but still sharing that one pod's
# fixed CPU/memory budget. Tune the slot count in the Dagster instance UI.
_EDXORG_S3_POOL = "edxorg_s3"

# Each batch is one dlt load of at most `budget_bytes` of source TSV (see
# ol_dlt.sources.edxorg_s3), so one Dagster run walks the backlog a batch at a
# time instead of holding a whole table's load in memory. The cap keeps a run
# from spinning forever on a source that never drains; the cursor is saved per
# batch, so the next run picks up where this one stopped. 11.1 TB of
# courseware_studentmodule at 4 GiB per batch is ~2,800 batches, so the
# backlog spans many runs by design.
_MAX_BATCHES_PER_RUN = 200


def _normalized_row_count(pipeline: Any, table_name: str) -> int:
    """Rows this pipeline's last load normalized into ``table_name``.

    Zero means the batch found no files the cursor had not already covered,
    which is how the loop learns the backlog is drained. Read from the trace
    rather than the load info because dagster-dlt hands back materializations,
    not the LoadInfo.
    """
    trace = pipeline.last_trace
    if trace is None or trace.last_normalize_info is None:
        return 0
    return trace.last_normalize_info.row_counts.get(table_name, 0)


def load_in_batches(
    *,
    context: AssetExecutionContext,
    dlt: DagsterDltResource,
    build_source: Callable[[], Any],
    pipeline: Any,
    resource_name: str,
) -> tuple[list[Any], int, int]:
    """Run one dlt load per byte budget until the table's backlog is drained.

    ``build_source`` returns a budgeted source, for one table or several whose
    progress ``resource_name`` counts (Google Ads counts its fetch log). Returns
    the last batch's materializations, how many batches ran, and the rows they
    loaded between them.

    A batch that normalizes zero rows means the cursor already covers every
    file in the landing zone, which is the only stop condition that does not
    need a second listing of the bucket. Each batch commits its own cursor, so
    a pod killed mid-run costs one batch rather than the run.
    """
    results: list[Any] = []
    rows_loaded = 0
    batches = 0

    for batch in range(1, _MAX_BATCHES_PER_RUN + 1):
        # A fresh source per batch: a DltSource's resources are generators,
        # spent once the batch that consumed them ends. Whatever the batches
        # of a run share, such as a listing, build_source closes over (see
        # sources_for_run).
        results = list(
            dlt.run(
                context=context,
                dlt_source=build_source(),
                loader_file_format="parquet",
            )
        )
        batches = batch
        batch_rows = _normalized_row_count(pipeline, resource_name)
        rows_loaded += batch_rows
        context.log.info(
            "Batch %s of %s loaded %s rows (%s total).",
            batch,
            resource_name,
            batch_rows,
            rows_loaded,
        )
        if batch_rows == 0:
            break
    else:
        context.log.warning(
            "%s hit the %s batch cap with rows still loading; the next run "
            "resumes from the saved cursor.",
            resource_name,
            _MAX_BATCHES_PER_RUN,
        )

    return results, batches, rows_loaded


def unreported_attempt(
    context: AssetExecutionContext,
    asset_key: AssetKey,
    partitions: list[str] | None = None,
) -> bool:
    """Tell whether an earlier attempt could have loaded rows nothing reports.

    Either another run planned the asset after its last materialization and has
    not materialized it, or this step already started once in this run (a step
    retry, or the daemon resuming a run whose pod died). Each batch commits its
    own cursor, so this attempt starts past those rows and reads as empty.

    The order of the events decides it, not which run wrote them, because a
    materialization can come from a run that did not plan the asset (the OCW
    course load reports the raw table's).

    :param context: The running step's context.
    :param asset_key: The asset to check.
    :param partitions: The partitions to check. A partition's run says nothing
        about another's, and the sensor queues them side by side.
    """
    step_key = context.get_step_execution_context().step.key
    step_starts = context.instance.get_records_for_run(
        context.run.run_id,
        of_type={DagsterEventType.STEP_START, DagsterEventType.STEP_RESTARTED},
    ).records
    if sum(record.event_log_entry.step_key == step_key for record in step_starts) > 1:
        return True
    records_filter = AssetRecordsFilter(asset_key, asset_partitions=partitions)
    # One planned event per partition of this run, then the one that matters.
    planned = [
        record
        for record in context.instance.fetch_planned_materializations(
            records_filter, limit=len(partitions or [asset_key]) + 1
        ).records
        if record.event_log_entry.run_id != context.run.run_id
    ]
    if not planned:
        return False
    latest = context.instance.fetch_materializations(records_filter, limit=1).records
    return not latest or planned[0].storage_id > latest[0].storage_id


def _previous_data_version(
    context: AssetExecutionContext,
    asset_key: AssetKey,
    partitions: list[str] | None = None,
) -> DataVersion | None:
    """Return the data version the asset's latest materialization recorded.

    None when ``unreported_attempt`` says this load may not be as empty as it
    looks, or when the asset has no materialization to take one from.
    """
    if unreported_attempt(context, asset_key, partitions):
        return None
    records = context.instance.fetch_materializations(
        AssetRecordsFilter(asset_key, asset_partitions=partitions), limit=1
    ).records
    if not records:
        return None
    event = records[0].event_log_entry.asset_materialization
    value = event.tags.get(DATA_VERSION_TAG) if event else None
    return None if value is None else DataVersion(value)


def drain(
    *,
    context: AssetExecutionContext,
    dlt: DagsterDltResource,
    build_source: Callable[[], Any],
    pipeline: Any,
) -> Iterator[MaterializeResult[Any]]:
    """Run ``load_in_batches`` and yield one materialization per asset.

    One, not one per batch: Dagster rejects a step that materializes the same
    asset twice. The last batch's metadata describes an empty catch-up load, so
    the counts that describe the whole run are added here.

    A run that loaded no rows keeps the previous data version. Every source
    drained here appends, so the table is unchanged, but these assets have no
    code version and Dagster would otherwise derive a new data version from the
    run id. The lakehouse dbt models rebuild on a parent's data version change,
    so each empty load (e.g. an OCW course republished with identical bytes)
    would rebuild everything below the raw table.
    """
    (resource_name,) = build_source().resources
    partitions = (
        list(context.partition_keys)
        if context.has_partition_key or context.has_partition_key_range
        else None
    )
    results, batches, rows_loaded = load_in_batches(
        context=context,
        dlt=dlt,
        build_source=build_source,
        pipeline=pipeline,
        resource_name=resource_name,
    )
    for result in results:
        yield MaterializeResult(
            asset_key=result.asset_key,
            metadata={
                **dict(result.metadata or {}),
                "batches": batches,
                "rows_loaded": rows_loaded,
            },
            data_version=(
                None
                if rows_loaded
                else _previous_data_version(context, result.asset_key, partitions)
            ),
        )


# Carried by the sweep and by every course load. The run coordinator's
# tag_concurrency_limits in ol-infrastructure (dagster_instance.yaml) caps runs
# with this key at one, so a load requested while another is starting waits in
# the queue. Loads no longer lose each other's state, so the cap is now what
# keeps them from contending to commit to one Iceberg table. The in-flight checks
# in schedules only keep the sensor and schedule from requesting runs that would sit
# there.
OCW_CONTENT_RUN_TAGS = {"ocw/content_load": "true"}

# A run tag that reads courses again whether or not they changed, e.g. after an
# extraction setting changed. On ocw_course_content_load it is "true" and forces
# the run's partitions. On canvas_content_ingest it lists course ids, separated
# by commas, and the run reads only those. A forced run reads each course once:
# the source takes it out of the set it was given once it is read. A forced OCW
# run without the OCW_CONTENT_RUN_TAGS queue tag fails.
FORCE_REREAD_TAG = "ol/force_reread"


def forced_canvas_courses(context: AssetExecutionContext) -> set[str] | None:
    """Return the Canvas course ids a run's tag forces, or None.

    :raises ValueError: The tag names no course.
    """
    value = context.run.tags.get(FORCE_REREAD_TAG)
    if value is None:
        return None
    courses = {course_id.strip() for course_id in value.split(",") if course_id.strip()}
    if not courses:
        msg = f"{FORCE_REREAD_TAG} names no Canvas course ids: {value!r}"
        raise ValueError(msg)
    context.log.info("Forcing %s Canvas courses: %s", len(courses), sorted(courses))
    return courses


def forced_ocw_courses(
    context: AssetExecutionContext, courses: list[str]
) -> set[str] | None:
    """Return the OCW courses a run's tag forces: all of its partitions, or None.

    :raises ValueError: The tag is not "true", or the run lacks the queue tag.
    """
    value = context.run.tags.get(FORCE_REREAD_TAG)
    if value is None:
        return None
    if value.lower() != "true":
        msg = f"{FORCE_REREAD_TAG} on an OCW course load is 'true', not {value!r}"
        raise ValueError(msg)
    if not OCW_CONTENT_RUN_TAGS.items() <= context.run.tags.items():
        # Without it the run skips the queue and commits beside another load.
        msg = f"A forced OCW course load needs the run tags {OCW_CONTENT_RUN_TAGS}"
        raise ValueError(msg)
    return set(courses)


def sources_for_run(
    build_source: Callable[..., Any], *, list_once: bool
) -> Callable[[], Any]:
    """Return the per-batch source factory for one run.

    With ``list_once``, every batch's source gets the same new
    ``edxorg_s3.FileListing``, so the run lists its files once and carves each
    batch from that listing instead of listing again per batch.
    """
    if list_once:
        return partial(build_source, listing=edxorg_s3.FileListing())
    return build_source


def build_batched_assets(  # noqa: PLR0913
    *,
    name: str,
    build_source: Callable[..., Any],
    pipeline: Any,
    translator: RawDataDltTranslator,
    pool: str | None = None,
    list_once: bool = False,
    run_kwargs: Callable[[AssetExecutionContext], dict[str, Any]] | None = None,
) -> AssetsDefinition:
    """Wrap a one-table budgeted source as an ``@dlt_assets`` op that drains it.

    ``build_source`` is called once for the asset definition, once per run for
    the table's name and once per batch (see ``drain``). Its single resource
    names the table. With ``list_once`` it also takes a ``listing`` keyword,
    one per run (see ``sources_for_run``). ``run_kwargs`` builds keywords from
    the run, once per run, that every batch's source gets.
    """

    @dlt_assets(
        dlt_source=build_source(),
        dlt_pipeline=pipeline,
        name=name,
        # group_name is set per-asset by the translator (scoped by source system).
        dagster_dlt_translator=translator,
        pool=pool,
    )
    def _asset(
        context: AssetExecutionContext, dlt: DagsterDltResource
    ) -> Iterable[Any]:
        extra = run_kwargs(context) if run_kwargs else {}
        yield from drain(
            context=context,
            dlt=dlt,
            build_source=sources_for_run(
                partial(build_source, **extra), list_once=list_once
            ),
            pipeline=pipeline,
        )

    return _asset


def _build_edxorg_s3_table_asset(table_name: str) -> AssetsDefinition:
    """Wrap one edxorg_s3 table as its own ``@dlt_assets`` op.

    One op per table (rather than one op looping over every table) lets
    Dagster's step executor run tables concurrently instead of a single huge
    table head-of-line-blocking every smaller table behind it in one
    sequential Python loop. Each table gets its own dlt pipeline_name (see
    ``edxorg_s3_pipeline_for``) so concurrent table loads never share a local
    working directory.
    """
    return build_batched_assets(
        name=f"edxorg_s3_{table_name}",
        build_source=lambda: edxorg_s3.edxorg_s3_source(tables=[table_name]),
        pipeline=edxorg_s3.edxorg_s3_pipeline_for(table_name),
        translator=EdxorgDltTranslator(),
        pool=_EDXORG_S3_POOL,
    )


edxorg_s3_table_assets = [
    _build_edxorg_s3_table_asset(table_name) for table_name in EDXORG_DB_TABLES
]

# The course archive assets in the edxorg and openedx code locations land one
# JSON Lines file of parsed XML blocks per course version; nothing else loads
# them into raw. The edxorg and openedx structure blocks are the same layout.
# One op per table, like edxorg_s3, so they drain independently. QA has no
# edX.org tables here: they are `qa: mirror`, and building their source under
# the qa profile raises (XmlBlocksTable.bucket_url_for).
course_xml_blocks_assets = [
    build_batched_assets(
        # course_xml_blocks_openedx etc. for the block tables, as before.
        name=table.pipeline_name.replace("__", "_"),
        build_source=partial(
            course_xml_blocks.course_xml_blocks_source, raw_table=raw_table
        ),
        pipeline=course_xml_blocks.course_xml_blocks_pipeline_for(raw_table),
        translator=RawDataDltTranslator(),
    )
    for raw_table, table in course_xml_blocks.TABLES.items()
    if table.ingested_under(DAGSTER_ENV)
]


# edX.org's daily program learner reports, which the edxorg code location copies
# into the landing zone. Replaced the Airbyte-loaded
# raw__edxorg__program_learner_report (ingestion/inventory/retired.yml).
edxorg_program_reports_assets = build_batched_assets(
    name="edxorg_program_learner_report",
    build_source=edxorg_program_reports.edxorg_program_reports_source,
    pipeline=edxorg_program_reports.edxorg_program_reports_pipeline(),
    translator=RawDataDltTranslator(),
)


# The Open edX tracking logs, one asset per deployment. Each replaced the
# Airbyte-loaded raw__<deployment>__openedx__tracking_logs, which is kept as the
# archive (ingestion/inventory/retired.yml). One listing per run: a full
# listing of a production bucket (264,950 to 473,863 files on 2026-10-27) takes
# 50 to 89 s, and the first runs walked ~331 (xpro), ~884 (mitxonline) and ~932
# (mitx) batches.
TRACKING_LOGS_DEPLOYMENTS = ("xpro", "mitxonline", "mitx")


def tracking_logs_table(deployment: str) -> str:
    """Return the raw table ol_dlt.sources.tracking_logs loads for a deployment."""
    return f"raw__{deployment}__openedx__tracking_log_events"


tracking_logs_assets = {
    deployment: build_batched_assets(
        name=f"{deployment}_tracking_logs",
        build_source=partial(
            tracking_logs.tracking_logs_source,
            raw_table=tracking_logs_table(deployment),
        ),
        pipeline=tracking_logs.tracking_logs_pipeline_for(
            tracking_logs_table(deployment)
        ),
        translator=RawDataDltTranslator(),
        list_once=True,
    )
    for deployment in TRACKING_LOGS_DEPLOYMENTS
}


# Canvas course files and text for MIT Learn's ContentFiles, and the tutor problem
# files. One load covers at most canvas_content.BUDGET_BYTES of archive members,
# and the first run extracts every course (~9,900 files through Tika on
# 2026-11-30). The tutor files land in a second table,
# raw__canvas__s3__tutor_problem_file, which has no asset of its own: dagster-dlt
# materializes one asset per resource.
canvas_content_assets = build_batched_assets(
    name="canvas_content_ingest",
    build_source=canvas_content.build_source,
    pipeline=canvas_content.canvas_content_pipeline,
    translator=RawDataDltTranslator(),
    run_kwargs=lambda context: {"force": forced_canvas_courses(context)},
)


# Resumes from the dlt cursor every run. A backfill is a deliberate
# `posthog_events_source(start_date=...)` invocation (see the source's
# __main__), not something a scheduled run can fall into.
#
# Batched because a single load holds all of its data in memory: the 7-day cold
# start (168 hourly objects) as one load OOMKilled every hourly run from
# 2026-09-22 on, so the cursor never moved. Each load now covers at most
# posthog_events.BUDGET_BYTES of export, and the loop stops at the first load
# that reads nothing. An hour object with no rows ends a run's loop early if it
# forms a load of its own; the next tick resumes from the cursor.
posthog_events_assets = build_batched_assets(
    name="posthog_events_ingest",
    build_source=posthog_events.build_source,
    pipeline=posthog_events.posthog_events_pipeline,
    translator=RawDataDltTranslator(),
)


# The GA4 and Search Console exports in mitol01's BigQuery, read as
# dagster-loading-<tier>@mitol01 through the federated credential
# ol-infrastructure mounts into this code location. Each load reads a bounded
# number of days and saves which it read, so a run drains the backlog a load at
# a time (the first run after a link reads every day exported so far).
ga4_events_assets = build_batched_assets(
    name="ga4_events_ingest",
    build_source=ga4_events.build_source,
    pipeline=ga4_events.ga4_events_pipeline,
    translator=RawDataDltTranslator(),
)
search_console_assets = [
    build_batched_assets(
        name=f"search_console_{table}_ingest",
        build_source=partial(search_console.build_source, table),
        pipeline=search_console.search_console_pipeline_for(table),
        translator=RawDataDltTranslator(),
    )
    for table in search_console.EXPORT_TABLES
]
# The days before the bulk export started, read once from the Search Analytics
# API and launched by hand: it has no schedule.
search_console_api_assets = build_batched_assets(
    name="search_console_api_ingest",
    build_source=search_console_api.build_source,
    pipeline=search_console_api.search_console_api_pipeline,
    translator=RawDataDltTranslator(),
)
# Each GA4 property's days before its BigQuery export, read once from the Data
# API and launched by hand: they have no schedule.
ga4_api_assets = [
    build_batched_assets(
        name=f"ga4_api_{property_name}_ingest",
        build_source=partial(ga4_api.build_source, property_name),
        pipeline=ga4_api.ga4_api_pipeline_for(property_name),
        translator=RawDataDltTranslator(),
    )
    for property_name in ga4_api.PROPERTIES
]


# One load covers at most ocw_content.BUDGET_BYTES of course files, and each
# load saves which courses it finished, so a run cut off mid-backlog resumes
# there. The first run extracts every course (~70,000 files through Tika);
# later runs read only the courses whose objects changed.
@dlt_assets(
    dlt_source=ocw_content.build_source(),
    dlt_pipeline=ocw_content.ocw_content_pipeline,
    name="ocw_content_ingest",
    dagster_dlt_translator=RawDataDltTranslator(),
)
def ocw_content_assets(
    context: AssetExecutionContext, dlt: DagsterDltResource
) -> Iterable[Any]:
    """Sweep the OCW live bucket, the only load that unpublishes a course."""
    yield from drain(
        context=context,
        dlt=dlt,
        build_source=ocw_content.build_source,
        pipeline=ocw_content.ocw_content_pipeline,
    )


OCW_COURSE_SLUGS_NAME = "ocw_course_slugs"
ocw_course_slugs = DynamicPartitionsDefinition(name=OCW_COURSE_SLUGS_NAME)
OCW_COURSE_LOAD_KEY = AssetKey(["ocw", "course_content_load"])
OCW_RAW_TABLE_KEY = AssetKey(["ol_warehouse_raw_data", ocw_content.RAW_TABLE])


class OcwCourseLoadTranslator(RawDataDltTranslator):
    """Key the per-course load apart from the table it writes.

    The table's asset stays unpartitioned. With 100 or more upstream partitions
    Dagster drops a dependency from data versioning
    (SKIP_PARTITION_DATA_VERSION_DEPENDENCY_THRESHOLD), and the five OCW models
    below the table rebuild on its data version.
    """

    def get_asset_spec(self, data: DltResourceTranslatorData) -> Any:
        """Return the raw-data spec under the per-course load's key."""
        return super().get_asset_spec(data).replace_attributes(key=OCW_COURSE_LOAD_KEY)


def report_raw_table(
    context: AssetExecutionContext,
    results: Iterable[MaterializeResult],
    courses: list[str],
) -> Iterator[MaterializeResult]:
    """Report the raw table for a course load, which is what its models watch.

    An empty load reports it too when an earlier attempt, of this partition or
    of a sweep, may have committed rows it never reported. Nothing else would
    rebuild the models for them before the next sweep. The report comes first,
    so a worker that dies after the result leaves no rows unreported.

    :param context: The running step's context.
    :param results: The load's results, from ``drain``.
    :param courses: The run's partitions.
    """
    for result in results:
        if (
            result.metadata["rows_loaded"]
            or unreported_attempt(context, OCW_COURSE_LOAD_KEY, courses)
            or unreported_attempt(context, OCW_RAW_TABLE_KEY)
        ):
            context.log_event(
                AssetMaterialization(
                    asset_key=OCW_RAW_TABLE_KEY,
                    metadata={"courses": courses},
                    tags={DATA_VERSION_TAG: context.run_id},
                )
            )
        yield result


# One partition per course: its load history, and a retry or backfill of it from
# the UI. A backfill of a contiguous range is one run, so a re-read of hundreds of
# courses does not start a pod for each. ocw_content_publish_sensor requests these.
# Launch one by hand with the OCW_CONTENT_RUN_TAGS run tag (ocw/content_load: true).
# The run queue's one-at-a-time cap and ocw_content_run_in_flight match on that run
# tag, and an asset's own tags do not become run tags, so an untagged run starts
# beside a sensor's load and the two contend to commit to the raw table.
@dlt_assets(
    dlt_source=ocw_content.build_source(),
    dlt_pipeline=ocw_content.ocw_course_pipeline,
    name="ocw_course_content_load",
    dagster_dlt_translator=OcwCourseLoadTranslator(),
    partitions_def=ocw_course_slugs,
    backfill_policy=BackfillPolicy.single_run(),
)
def ocw_course_load_assets(
    context: AssetExecutionContext, dlt: DagsterDltResource
) -> Iterable[Any]:
    """Load the courses of the run's partitions, each only if it changed.

    With the ``FORCE_REREAD_TAG`` run tag set to "true", each is read once
    whether or not it changed.
    """
    courses = list(context.partition_keys)
    force = forced_ocw_courses(context, courses)
    context.log.info(
        "Loading %s OCW courses%s: %s",
        len(courses),
        " (forced)" if force else "",
        courses,
    )
    yield from report_raw_table(
        context,
        drain(
            context=context,
            dlt=dlt,
            build_source=partial(ocw_content.build_source, courses, force=force),
            pipeline=ocw_content.ocw_course_pipeline,
        ),
        courses,
    )


defs = Definitions(
    assets=with_failure_hooks(
        [
            oll_assets,
            mitpe_assets,
            google_ads_assets,
            google_ads_history_assets,
            mit_climate_assets,
            mit_edx_programs_assets,
            podcast_rss_assets,
            keycloak_assets,
            *([superset_app_assets] if superset_app_assets else []),
            *([mitxonline_app_assets] if mitxonline_app_assets else []),
            *([xpro_app_assets] if xpro_app_assets else []),
            *([micromasters_app_assets] if micromasters_app_assets else []),
            *qa_first_app_database_assets.values(),
            *([mailgun_assets] if mailgun_assets else []),
            *([emeritus_assets] if emeritus_assets else []),
            *hubspot_assets.values(),
            *([zendesk_assets] if zendesk_assets else []),
            youtube_assets,
            see_assets,
            openlearning_assets,
            medium_assets,
            posthog_events_assets,
            ga4_events_assets,
            *search_console_assets,
            search_console_api_assets,
            *ga4_api_assets,
            ocw_content_assets,
            canvas_content_assets,
            ocw_course_load_assets,
            *edxorg_s3_table_assets,
            *course_xml_blocks_assets,
            edxorg_program_reports_assets,
            *tracking_logs_assets.values(),
        ]
    ),
)
