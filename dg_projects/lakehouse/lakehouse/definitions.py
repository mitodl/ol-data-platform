"""ELT assets for the data lakehouse."""

import json
import os
import re
from datetime import timedelta

from dagster import (
    AssetSelection,
    AssetSpec,
    AutomationConditionSensorDefinition,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    Definitions,
    FreshnessPolicy,
    RunConfig,
    ScheduleDefinition,
    define_asset_job,
    with_source_code_references,
)
from dagster_airbyte import (
    AirbyteConnectionTableProps,
    DagsterAirbyteTranslator,
    build_airbyte_assets_definitions,
)
from dagster_dbt import DbtCliResource
from dagster_dbt.asset_utils import (
    get_asset_key_for_model,
    get_manifest_and_translator_from_dbt_assets,
)
from ol_dbt_cli.lib.data_contracts import load_contracts
from ol_dbt_cli.lib.inventory import load_units, render_dagster_intervals
from ol_orchestrate.lib.constants import DAGSTER_ENV, VAULT_ADDRESS
from ol_orchestrate.lib.failures import with_failure_hooks
from ol_orchestrate.lib.runs import no_run_in_flight
from ol_orchestrate.lib.sentry import init_sentry
from ol_orchestrate.lib.utils import authenticate_vault, unauthenticated_vault
from ol_orchestrate.resources.api_client_factory import ApiClientFactory
from ol_orchestrate.resources.trino_maintenance import TrinoMaintenanceResource

from lakehouse.assets.airbyte_drift import airbyte_inventory_drift
from lakehouse.assets.history_load_guard import (
    build_history_load_guard_checks,
    build_unit_history_load_guards,
)
from lakehouse.assets.iceberg_maintenance import (
    WAREHOUSE_ENV,
    iceberg_dbt_layer_maintenance,
    iceberg_raw_layer_maintenance,
)
from lakehouse.assets.iceberg_orphan_files import (
    ICEBERG_DBT_LAYER_ORPHAN_FILES_DELETE_ENVIRONMENTS,
    ICEBERG_ORPHAN_FILES_DELETE_ENVIRONMENTS,
    ICEBERG_ORPHAN_FILES_MIN_AGE_DAYS,
    IcebergOrphanFilesConfig,
    iceberg_dbt_layer_orphan_files,
    iceberg_raw_orphan_files,
)
from lakehouse.assets.lake_orphan_sweep import (
    LAKE_ORPHAN_SWEEP_DELETE_ENVIRONMENTS,
    LAKE_ORPHAN_SWEEP_MIN_AGE_DAYS,
    LakeOrphanSweepConfig,
    lake_orphan_sweep,
)
from lakehouse.assets.lakehouse.dbt import (
    DBT_REPO_DIR,
    DBT_TARGET,
    dbt_docs_artifacts_job,
    dbt_project,
    dbt_source_freshness_job,
    dimensional_schema_change_checks,
    full_dbt_project,
)
from lakehouse.assets.lakehouse.dbt_parallel import starrocks_parallel_build_job
from lakehouse.assets.lakehouse.dbt_starrocks import (
    UNBUILDABLE_VIEW_KEYS,
    starrocks_dbt_assets,
    starrocks_dbt_cli,
)
from lakehouse.assets.qa_mirror import (
    build_qa_mirror_assets,
    build_qa_mirror_checks,
    qa_mirror_plan_schedules,
    qa_mirror_refresh_schedules,
)
from lakehouse.assets.qa_observation_drift import qa_observation_drift
from lakehouse.assets.starrocks_mv_refresh import refresh_starrocks_analytics_mvs
from lakehouse.assets.superset import (
    build_superset_dataset_assets,
    superset_dataset_keys,
)
from lakehouse.lib.automation_targets import (
    OCW_LEARN_MODELS,
    dbt_automation_target,
    dbt_job_target,
    learn_integrations_qa_target,
    ocw_learn_target,
    staging_after_load_target,
    sync_and_stage_target,
)
from lakehouse.lib.contract_freshness import (
    contract_freshness_bounds,
    dbt_model_key_lookup,
    default_policy_keys,
    find_contracts_dir,
    with_freshness_policies,
)
from lakehouse.lib.dbt_environment import (
    DBT_AUTOMATION_ENABLED,
    ICEBERG_MAINTENANCE_ENGINE,
    STARROCKS_HOST_MAP,
    STARROCKS_IS_LOCAL,
)
from lakehouse.lib.executor import executor_for_environment
from lakehouse.lib.history_load_guard import guarded_tables, non_airbyte_load_groups
from lakehouse.lib.inventory import INVENTORY_DIR
from lakehouse.lib.non_airbyte_staging import (
    non_airbyte_raw_tables,
    staged_after_load_raw_tables,
    staging_models_reading,
)
from lakehouse.lib.openmetadata_asset_checks import (
    DEFAULT_LAKE_DATABASE,
    DEFAULT_LAKE_SERVICE,
    table_fqns_by_asset_key,
)
from lakehouse.lib.scheduled_automation import schedules_for_environment
from lakehouse.resources.airbyte import AirbyteOSSWorkspace
from lakehouse.resources.dbt_s3_artifacts import DbtS3ArtifactsResource
from lakehouse.resources.starrocks import StarRocksResource
from lakehouse.resources.starrocks_iceberg_maintenance import (
    StarRocksIcebergMaintenanceResource,
)
from lakehouse.resources.superset_api import SupersetApiClientFactory
from lakehouse.sensors import (
    build_asset_check_openmetadata_sensor,
    build_freshness_openmetadata_reconcile_schedule,
    build_freshness_openmetadata_sensor,
    iceberg_snapshot_pointer_lag_sensor,
    iceberg_snapshot_pointer_repair_job,
)

init_sentry("lakehouse")

trino_host_map = {
    "dev": "mitol-ol-data-lake-production.trino.galaxy.starburst.io",
    "ci": "mitol-ol-data-lake-qa-0.trino.galaxy.starburst.io",
    "qa": "mitol-ol-data-lake-qa-0.trino.galaxy.starburst.io",
    "production": "mitol-ol-data-lake-production.trino.galaxy.starburst.io",
}

trino_catalog_map = {
    "dev": "ol_data_lake_production",
    "ci": "ol_data_lake_qa",
    "qa": "ol_data_lake_qa",
    "production": "ol_data_lake_production",
}

# QA and Production each run their own, entirely separate Vault deployment, so
# the mount name itself doesn't carry an env suffix -- the Vault server (not
# the mount path) is what scopes the environment. Matches the "database-starrocks"
# mount convention used by bin/starrocks-auth and ol_dbt_cli/commands/starrocks.py.
STARROCKS_VAULT_MOUNT = "database-starrocks"

airbyte_host_map = {
    "dev": "https://api-airbyte-qa.odl.mit.edu",
    "ci": "https://api-airbyte-qa.odl.mit.edu",
    "qa": "https://api-airbyte-qa.odl.mit.edu",
    "production": "https://api-airbyte.odl.mit.edu",
}

airbyte_host = os.environ.get("DAGSTER_AIRBYTE_HOST", airbyte_host_map[DAGSTER_ENV])

# Allow skipping Airbyte loading for local development
# Set SKIP_AIRBYTE=1 to disable Airbyte connection and asset loading
SKIP_AIRBYTE = os.environ.get("SKIP_AIRBYTE", "").lower() in ("1", "true", "yes")

# Determine dagster URL based on environment. The dbt target is resolved once in
# lakehouse.assets.lakehouse.dbt (DBT_TARGET) and shared by the DbtProject and the
# DbtCliResource so the parsed asset graph matches what executes.
if DAGSTER_ENV == "dev":
    dagster_url = "http://localhost:3000"
elif DAGSTER_ENV == "ci":
    dagster_url = "https://pipelines-ci.odl.mit.edu"
else:
    dagster_url = (
        "https://pipelines.odl.mit.edu"
        if DAGSTER_ENV == "production"
        else "https://pipelines-qa.odl.mit.edu"
    )

# Initialize vault with proper auth
try:
    vault = authenticate_vault(DAGSTER_ENV, VAULT_ADDRESS)
    vault_authenticated = True
except Exception as e:  # noqa: BLE001 (resilient loading)
    # If vault auth fails (e.g., in testing without credentials),
    # create a mock vault to allow the code to load
    import warnings

    warnings.warn(
        f"Failed to authenticate with Vault: {e}. Using mock configuration.",
        stacklevel=2,
    )
    vault = unauthenticated_vault(VAULT_ADDRESS)
    vault_authenticated = False
    dagster_url = "http://localhost:3000"

# Airbyte's community edition has one API application, the instance admin. The
# airbyte stack in ol-infrastructure writes its client credential here.
airbyte_client_credential = (
    vault.client.secrets.kv.v2.read_secret_version(
        path="dagster-api-client",
        mount_point="secret-airbyte",
        raise_on_deleted_version=True,
    )["data"]["data"]
    if vault_authenticated and not SKIP_AIRBYTE
    else {"client_id": "mock_client_id", "client_secret": "mock_client_secret"}
)

airbyte_workspace = (
    AirbyteOSSWorkspace(
        api_server=airbyte_host,
        client_id=airbyte_client_credential["client_id"],
        client_secret=airbyte_client_credential["client_secret"],
        request_timeout=60,  # Allow up to a minute for Airbyte requests
        # The delay doubles per retry (5, 10, 20, 40), so a request that is
        # refused straight away waits up to 75 seconds for the API to come
        # back; one that hangs also spends request_timeout on each of its five
        # attempts. The 502 burst on 2026-10-07 ran
        # from about 00:03:45Z to 00:04:45Z, longer than the library's three
        # retries at a quarter second apart.
        request_max_retries=4,
        request_retry_delay=5,
        # Attach to a sync that is already in flight rather than raising. The
        # automation condition and Airbyte's own scheduler both launch syncs, so
        # a tick landing on top of a running sync is routine, not exceptional --
        # left at the library default of False it raised "Found sync job for
        # connection_id=... already running" across ten connections.
        poll_previous_running_sync=True,
        # Leave the Airbyte job running when the run worker is terminated. Run
        # pods are preempted and the monitoring daemon resumes them, so the
        # library default of True cancels a healthy sync that the resumed
        # worker would have attached to: it then finds nothing in flight, POSTs
        # a new job while the cancelled one winds down and gets a 409, and any
        # other run attached to the same job fails with "Job was cancelled".
        # The cost is that terminating a run in Dagster no longer stops the
        # sync; cancel it in Airbyte.
        cancel_on_termination=False,
    )
    if not SKIP_AIRBYTE
    else None
)

dbt_config = {
    "project_dir": str(DBT_REPO_DIR),
    "profiles_dir": str(DBT_REPO_DIR),
    "target": DBT_TARGET,
}
dbt_cli = DbtCliResource(**dbt_config)


class OLAirbyteTranslator(DagsterAirbyteTranslator):
    """A custom Dagster-Airbyte translator for OL's data platform."""

    def get_asset_spec(self, props: AirbyteConnectionTableProps) -> AssetSpec:
        default_spec = super().get_asset_spec(props)
        return default_spec.replace_attributes(
            # This key_prefix is how Dagster knows to map the Airbyte outputs to the dbt
            # sources, since they are defined as ol_warehouse_raw_data in the
            # sources.yml files. (TMM 2023-01-18)
            key=default_spec.key.with_prefix("ol_warehouse_raw_data"),
            # Airbyte uses the unicode "right arrow" (U+2192) in the connection names
            # for separating the source and destination. This selects the source name
            # specifier and converts it to a lowercased, underscore separated string.
            group_name=re.sub(
                r"[^A-Za-z0-9_]", "", re.sub(r"[-\s]+", "_", props.connection_name)
            )
            .strip("_")
            .lower(),
        )


try:
    if SKIP_AIRBYTE:
        import warnings

        warnings.warn(
            "SKIP_AIRBYTE is set. Airbyte assets will not be loaded.", stacklevel=2
        )
        airbyte_assets = []
    else:
        airbyte_assets = build_airbyte_assets_definitions(
            workspace=airbyte_workspace,
            dagster_airbyte_translator=OLAirbyteTranslator(),
            connection_selector_fn=(
                lambda conn: conn.name.lower().endswith("s3 data lake")
            ),
        )
except Exception as e:  # noqa: BLE001
    # If Airbyte connection fails, create empty list to allow code to load
    import warnings

    warnings.warn(
        f"Failed to load Airbyte assets: {e}. Using empty asset list.", stacklevel=2
    )
    airbyte_assets = []

# This section creates a separate job and schedule for each Airbyte connection that will
# materialize the tables for that connection and any associated dbt staging models for
# those tables. The eager auto materialize policy will then take effect for any
# downstream dbt models that are dependent on those staging models being completed.
#
# That last sentence now holds only in DBT_AUTOMATION_ENVIRONMENTS. Outside it,
# nothing downstream carries an AutomationCondition, so one of these
# runs builds its staging models and stops -- deliberately, since a QA build of a
# union model emits data that looks fine while silently dropping rows. It also
# means starting one of these in QA cannot walk the graph to a full build; RFC
# 12711 step 8 is what adds `qa` to DBT_AUTOMATION_ENVIRONMENTS.
group_names: set[str] = set()
for assets_def in airbyte_assets:
    group_names.update(g for g in assets_def.group_names_by_key.values())

# Sync cadence per Airbyte group, rendered from each connection's
# `sync_interval_hours` in ingestion/inventory (INGESTION_INVENTORY_SPEC §5). A
# group missing here falls through to the 24-hour default below with no error,
# which is why this is generated rather than typed: the hand-kept literal it
# replaces had to match connection-derived names character for character.
inventory_units = load_units(INVENTORY_DIR)
group_name_to_interval: dict[str, int] = {}
if DAGSTER_ENV == "production":
    group_name_to_interval = render_dagster_intervals(inventory_units)
    if not group_name_to_interval:
        # An empty render means the inventory was not found or holds no
        # production connection. Carrying on would drop every 6- and 12-hour
        # sync to daily without a word, so refuse to load instead.
        msg = f"No sync intervals rendered from the inventory at {INVENTORY_DIR}."
        raise RuntimeError(msg)
    # A single live group the inventory does not cover (a connection created or
    # renamed in the UI) warns rather than raises, because failing here would
    # take the whole code location down for it. airbyte_inventory_drift reports
    # the connection behind it as undeclared.
    if uncovered := sorted(group_names - group_name_to_interval.keys()):
        import warnings

        warnings.warn(
            f"No inventory sync interval for Airbyte group(s) {uncovered}; "
            "they fall back to 24 hours.",
            stacklevel=2,
        )

# The load-side raw history guard (lakehouse.lib.history_load_guard) on the
# guarded raw tables another code location loads (dlt, in data_loading): one
# check per inventory unit, which history_load_guard_automation_sensor requests
# after each load, since no job here runs that load. Where dbt automation is off
# the snapshots do not run on their own, so neither do these checks (they can
# still be run by hand).
#
# A paused Airbyte connection can still declare one of these tables, and a
# sync_and_stage_* job selects the checks on its group's assets. The jobs below
# leave these checks out, or a failed run of that job would leave the check
# unexecuted against the latest load and hold the snapshot.
guarded = guarded_tables(
    get_manifest_and_translator_from_dbt_assets([full_dbt_project])[0]
)
non_airbyte_load_group_by_key = non_airbyte_load_groups(inventory_units)
unit_history_load_guard_checks, unit_history_load_guard_sensors = (
    build_unit_history_load_guards(
        guarded, non_airbyte_load_group_by_key, automated=DBT_AUTOMATION_ENABLED
    )
)

airbyte_asset_jobs = []
airbyte_update_schedules = []
group_count = len(group_names)
for group_name in group_names:
    job = define_asset_job(
        name=f"sync_and_stage_{group_name}",
        selection=sync_and_stage_target(group_name, unit_history_load_guard_checks),
    )
    interval = group_name_to_interval.get(group_name, 24)  # default to 24 hours
    # No offset needed - K8s autoscaling handles concurrent syncs
    start_hour = 0

    # Compute explicit run hours (e.g. [0, 12] for 12-hour interval starting at 0)
    hours = [(start_hour + i * interval) % 24 for i in range(24 // interval)]
    hours_str = ",".join(str(h) for h in sorted(hours))

    airbyte_update_schedules.append(
        ScheduleDefinition(
            name=f"daily_sync_and_stage_{group_name}",
            cron_schedule=f"0 {hours_str} * * *",
            job=job,
            execution_timezone="UTC",
            default_status=DefaultScheduleStatus.STOPPED,
        )
    )
    airbyte_asset_jobs.append(job)

dbt_models_for_superset_datasets = {
    "mart",
    "reporting",
    "dimensional",
}  # relevant dbt models to sync with superset
# The dimensional layer is what reporting models are built on, not an end-user
# surface, and its facts carry user keys and free text with no RLS. Published by
# default, tfact_feedback reached Superset and ad-hoc charts read it. Dropping a
# table from this set only stops refreshing its dataset; deleting the dataset in
# Superset is a separate, manual step.
superset_opt_in_layers = {"dimensional"}

# Freshness policies on the layers the business actually reads. Deliberately not
# applied to every dbt asset: staging and intermediate models are refreshed on
# their own cadences and would generate far more noise than signal. The
# FreshnessDaemon evaluates them; freshness_failure_sensor (delivery) posts each
# asset that turns FAIL to Slack. default_policy_keys leaves out the tables in
# these groups that are not rebuilt on a schedule.
FRESHNESS_POLICY_GROUPS = {"mart", "reporting", "dimensional"}

# 26 hours against the 24-hour default sync cadence: a nightly build that runs a
# little late must not page anyone.
LAYER_FRESHNESS_POLICY = FreshnessPolicy.time_window(fail_window=timedelta(hours=26))

# A model with a data contract SLA (contracts/) fails at that bound instead, in
# any group, so the contract is the one place its freshness is declared.
dbt_contract_bounds = contract_freshness_bounds(
    load_contracts(find_contracts_dir()),
    dbt_model_key_lookup(full_dbt_project),
)
full_dbt_project = with_freshness_policies(
    full_dbt_project,
    default_keys=default_policy_keys(
        full_dbt_project.keys,
        *get_manifest_and_translator_from_dbt_assets([full_dbt_project])[:2],
        groups=FRESHNESS_POLICY_GROUPS,
    ),
    default_policy=LAYER_FRESHNESS_POLICY,
    contract_bounds=dbt_contract_bounds,
)
dbt_model_keys = full_dbt_project.keys

TRINO_SUPERSET_DATABASE_ID = int(os.environ.get("TRINO_SUPERSET_DATABASE_ID", "1"))
STARROCKS_SUPERSET_DATABASE_ID = int(
    os.environ.get(
        "STARROCKS_SUPERSET_DATABASE_ID",
        "3" if DAGSTER_ENV == "production" else "4",
    )
)
if TRINO_SUPERSET_DATABASE_ID == STARROCKS_SUPERSET_DATABASE_ID:
    msg = (
        f"TRINO_SUPERSET_DATABASE_ID ({TRINO_SUPERSET_DATABASE_ID}) and "
        f"STARROCKS_SUPERSET_DATABASE_ID ({STARROCKS_SUPERSET_DATABASE_ID}) "
        "must be different values. Check your environment configuration."
    )
    raise ValueError(msg)
_schema_base = "ol_warehouse_production"

superset_model_keys = superset_dataset_keys(
    dbt_model_keys,
    *get_manifest_and_translator_from_dbt_assets([full_dbt_project])[:2],
    layers=dbt_models_for_superset_datasets,
    opt_in_layers=superset_opt_in_layers,
)
superset_assets = build_superset_dataset_assets(
    superset_model_keys,
    database_id=TRINO_SUPERSET_DATABASE_ID,
    database_name="trino",
    schema_base=_schema_base,
)
superset_starrocks_assets = build_superset_dataset_assets(
    superset_model_keys,
    database_id=STARROCKS_SUPERSET_DATABASE_ID,
    database_name="starrocks",
    schema_base=_schema_base,
)

# Iceberg maintenance schedules.
#
# 02:00 UTC: dbt layer (after nightly Airbyte syncs complete, before business hours)
# 03:00 UTC: raw layer (staggered to avoid concurrent Glue/S3 load with dbt layer)
#
# The dbt-layer schedule defaults to STOPPED and is started in the Dagster UI.
# The raw-layer schedule is RUNNING where it is registered: left STOPPED it was
# registered in QA and never ticked, so nothing expired the snapshots QA's own
# raw loads leave behind. An instance where it has been started or stopped in
# the UI keeps that state.
iceberg_dbt_maintenance_schedule = ScheduleDefinition(
    name="iceberg_dbt_maintenance_nightly",
    job=define_asset_job(
        name="iceberg_dbt_maintenance_job",
        selection=AssetSelection.assets(iceberg_dbt_layer_maintenance),
    ),
    cron_schedule="0 2 * * *",
    execution_timezone="UTC",
    default_status=DefaultScheduleStatus.STOPPED,
)

iceberg_raw_maintenance_schedule = ScheduleDefinition(
    name="iceberg_raw_maintenance_nightly",
    job=define_asset_job(
        name="iceberg_raw_maintenance_job",
        selection=AssetSelection.assets(iceberg_raw_layer_maintenance),
    ),
    cron_schedule="0 3 * * *",
    execution_timezone="UTC",
    default_status=DefaultScheduleStatus.RUNNING,
)

# Weekly, not nightly: an orphan has to be LAKE_ORPHAN_SWEEP_MIN_AGE_DAYS old
# before the sweep will touch it, and the buckets keep a deleted object as a
# noncurrent version for weeks afterwards, so a daily run reclaims nothing
# sooner. Sunday 05:00 UTC is after the 02:00 and 03:00 maintenance runs.
#
# RUNNING where it is registered. The asset decides what a tick may do: it
# deletes only in LAKE_ORPHAN_SWEEP_DELETE_ENVIRONMENTS and reports elsewhere.
lake_orphan_sweep_schedule = ScheduleDefinition(
    name="lake_orphan_sweep_weekly",
    job=define_asset_job(
        name="lake_orphan_sweep_job",
        selection=AssetSelection.assets(lake_orphan_sweep),
        config=RunConfig(
            ops={
                "lake_orphan_sweep": LakeOrphanSweepConfig(
                    min_age_days=LAKE_ORPHAN_SWEEP_MIN_AGE_DAYS,
                    delete=DAGSTER_ENV in LAKE_ORPHAN_SWEEP_DELETE_ENVIRONMENTS,
                )
            }
        ),
    ),
    cron_schedule="0 5 * * 0",
    execution_timezone="UTC",
    default_status=DefaultScheduleStatus.RUNNING,
)

# Weekly for the same reasons as the sweep above, and an hour after it. Sunday
# 06:00 UTC is also after that night's 03:00 raw snapshot expiry, which is what
# turns files into orphans.
#
# RUNNING where it is registered. The asset decides what a tick may do: it
# deletes only in ICEBERG_ORPHAN_FILES_DELETE_ENVIRONMENTS and reports elsewhere.
iceberg_raw_orphan_files_schedule = ScheduleDefinition(
    name="iceberg_raw_orphan_files_weekly",
    job=define_asset_job(
        name="iceberg_raw_orphan_files_job",
        selection=AssetSelection.assets(iceberg_raw_orphan_files),
        config=RunConfig(
            ops={
                "iceberg_raw_orphan_files": IcebergOrphanFilesConfig(
                    min_age_days=ICEBERG_ORPHAN_FILES_MIN_AGE_DAYS,
                    delete=DAGSTER_ENV in ICEBERG_ORPHAN_FILES_DELETE_ENVIRONMENTS,
                )
            }
        ),
    ),
    cron_schedule="0 6 * * 0",
    execution_timezone="UTC",
    default_status=DefaultScheduleStatus.RUNNING,
)

# The same pass over the dbt-layer databases, after the raw one (its production
# delete runs took up to two hours) and that night's 02:00 dbt-layer snapshot
# expiry. Deletes only in ICEBERG_DBT_LAYER_ORPHAN_FILES_DELETE_ENVIRONMENTS and
# reports elsewhere.
iceberg_dbt_layer_orphan_files_schedule = ScheduleDefinition(
    name="iceberg_dbt_layer_orphan_files_weekly",
    job=define_asset_job(
        name="iceberg_dbt_layer_orphan_files_job",
        selection=AssetSelection.assets(iceberg_dbt_layer_orphan_files),
        config=RunConfig(
            ops={
                "iceberg_dbt_layer_orphan_files": IcebergOrphanFilesConfig(
                    min_age_days=ICEBERG_ORPHAN_FILES_MIN_AGE_DAYS,
                    delete=DAGSTER_ENV
                    in ICEBERG_DBT_LAYER_ORPHAN_FILES_DELETE_ENVIRONMENTS,
                )
            }
        ),
    ),
    cron_schedule="0 9 * * 0",
    execution_timezone="UTC",
    default_status=DefaultScheduleStatus.RUNNING,
)

# Regenerate dbt docs artifacts (manifest.json + catalog.json) for OpenMetadata
# once daily. Decoupled from model materialization because catalog generation
# recompiles the whole project and queries every relation. Default RUNNING so it
# starts on its first deploy to an environment that registers it (QA); production
# keeps the state it was switched on with.
dbt_docs_artifacts_schedule = ScheduleDefinition(
    name="dbt_docs_artifacts_daily",
    job=dbt_docs_artifacts_job,
    cron_schedule="0 4 * * *",
    execution_timezone="UTC",
    default_status=DefaultScheduleStatus.RUNNING,
)

# Builds the tag:starrocks dbt models against StarRocks, then refreshes their
# downstream manual-refresh MVs. STOPPED by default -- enable it in the Dagster
# UI after verifying the first manual run succeeds. Leaves out the views this
# environment's lake cannot build (STARROCKS_ABSENT_SOURCES).
#
# QA ticks at 07:00: learn_integrations_qa_daily starts at 05:30 and builds the
# dimensional tables these views read, and its full build took 43 minutes
# (run a59c0acd, 2026-11-23). At 06:00 the views would read tables mid-rebuild.
b2b_analytics_starrocks_schedule = ScheduleDefinition(
    name="b2b_analytics_starrocks_nightly",
    job=define_asset_job(
        name="b2b_analytics_starrocks_job",
        selection=AssetSelection.assets(starrocks_dbt_assets).downstream(
            include_self=True
        )
        - AssetSelection.assets(*UNBUILDABLE_VIEW_KEYS),
    ),
    cron_schedule="0 7 * * *" if DAGSTER_ENV == "qa" else "0 6 * * *",
    execution_timezone="UTC",
    default_status=DefaultScheduleStatus.STOPPED,
)

# Run dbt source freshness daily at 06:00 UTC, chosen to fall after the nightly
# ingest and dbt build window (the dbt layer materializes around 02:00 UTC),
# publishing sources.json to S3 for OpenMetadata. Default STOPPED; enable in
# production after the first manual run confirms the configured loaded_at_field
# expressions resolve against the warehouse.
dbt_source_freshness_schedule = ScheduleDefinition(
    name="dbt_source_freshness_daily",
    job=dbt_source_freshness_job,
    cron_schedule="0 6 * * *",
    execution_timezone="UTC",
    default_status=DefaultScheduleStatus.STOPPED,
)

# Airbyte inventory drift. Daily, which is exactly step 8's acceptance
# criterion — "a connection edited in the UI is reported within a day". Runs
# ahead of the ingestion schedules, so a report describes the workspace as it
# was configured for the day's syncs.
#
# Gated on SKIP_AIRBYTE with the assets above: the asset requires the `airbyte`
# resource, which is not registered when that flag is set, and a definition
# asking for an absent resource fails the whole code location at load.
airbyte_drift_assets = [] if SKIP_AIRBYTE else [airbyte_inventory_drift]
airbyte_drift_schedules = (
    []
    if SKIP_AIRBYTE
    else [
        (
            "airbyte_inventory_drift_daily",
            ScheduleDefinition(
                name="airbyte_inventory_drift_daily_schedule",
                job=define_asset_job(
                    name="airbyte_inventory_drift_daily_job",
                    selection=AssetSelection.assets(airbyte_inventory_drift),
                ),
                cron_schedule="0 3 * * *",
                execution_timezone="UTC",
                # RUNNING, unlike the dbt maintenance schedule above that someone
                # starts by hand: left at Dagster's STOPPED default this never
                # ticked in production (no SchedulerDaemon evaluation of it in
                # the 30 days to 2026-09-26). It only reads, and
                # SCHEDULE_ENVIRONMENTS registers it in production alone.
                default_status=DefaultScheduleStatus.RUNNING,
            ),
        )
    ]
)

# Production only: the mirror reads production and writes QA, and QA's StarRocks
# role is denied production Glue. Registered in no other environment, so there
# is nothing a QA or dev code location could run against production by mistake.
qa_mirror_assets = build_qa_mirror_assets() if DAGSTER_ENV == "production" else []
qa_mirror_checks = build_qa_mirror_checks() if DAGSTER_ENV == "production" else []
qa_mirror_schedules = [
    *(("qa_mirror_monthly", s) for s in qa_mirror_refresh_schedules(qa_mirror_assets)),
    *(("qa_mirror_plan_daily", s) for s in qa_mirror_plan_schedules(qa_mirror_checks)),
]

# QA only: it describes ol_warehouse_qa_raw, and the QA role is the one already
# reading those tables (iceberg_raw_orphan_files). Daily, so a load or a
# hand-run mirror that lands a table is reported within a day. 05:00 so the
# monthly mirror refresh (06:00 on the 1st), which drops each table before it
# recreates it, has most of a day to finish before the next drift run.
qa_observation_drift_assets = [qa_observation_drift] if DAGSTER_ENV == "qa" else []
qa_observation_drift_schedules = (
    [
        (
            "qa_observation_drift_daily",
            ScheduleDefinition(
                name="qa_observation_drift_daily_schedule",
                job=define_asset_job(
                    name="qa_observation_drift_daily_job",
                    selection=AssetSelection.assets(qa_observation_drift),
                ),
                cron_schedule="0 5 * * *",
                execution_timezone="UTC",
                default_status=DefaultScheduleStatus.RUNNING,
            ),
        )
    ]
    if qa_observation_drift_assets
    else []
)

# The PostHog staging models are fed by a dlt source rather than an Airbyte
# connection, so no `sync_and_stage_*` job covers them (see non_airbyte_staging).
# They get their own hourly schedule because the source lands an hour at a time;
# the rest of that class is built daily below.
#
# data_loading lands the closed hour at :20 (see its posthog_events_ingest
# schedule for the measured export lag); :35 leaves the load room to finish.
POSTHOG_STAGING_MODELS = (
    "stg__posthog__learn__s3__search_update_events",
    "stg__posthog__learn__s3__learning_resource_events",
)
# The StarRocks half of the production parallel run (lakehouse.lib.parallel_build).
# 13:00 UTC follows the 12:00 burst of the Trino build, so the two builds read
# raw a few hours apart rather than half a day, and the run ends well before the
# 00:00-08:00 UTC window. STOPPED by default: the seeded tables have to be in
# place first, and the job refuses to start without them.
STARROCKS_PARALLEL_BUILD_SCHEDULE_NAME = "starrocks_parallel_build_daily"
starrocks_parallel_build_schedule = ScheduleDefinition(
    name=STARROCKS_PARALLEL_BUILD_SCHEDULE_NAME,
    job=starrocks_parallel_build_job,
    cron_schedule="0 13 * * *",
    execution_timezone="UTC",
    should_execute=no_run_in_flight(STARROCKS_PARALLEL_BUILD_SCHEDULE_NAME),
    default_status=DefaultScheduleStatus.STOPPED,
)

POSTHOG_STAGING_SCHEDULE_NAME = "posthog_staging_hourly"
posthog_staging_schedule = ScheduleDefinition(
    name=POSTHOG_STAGING_SCHEDULE_NAME,
    job=define_asset_job(
        name="posthog_staging_job",
        # Staging only: dbt_automation_sensor targets their children, so
        # selecting those here would build them twice.
        selection=AssetSelection.keys(
            *(
                get_asset_key_for_model([full_dbt_project], model)
                for model in POSTHOG_STAGING_MODELS
            )
        ),
    ),
    cron_schedule="35 * * * *",
    execution_timezone="UTC",
    # A run takes minutes, but over an hour while the morning staging builds
    # hold Trino. Two runs of an incremental model then both create its
    # __dbt_tmp table, and both fail (2026-12-12 and 12-13).
    should_execute=no_run_in_flight(POSTHOG_STAGING_SCHEDULE_NAME),
    # Trino ends a query at 240 minutes, so a run still going after that is
    # hung, and it would otherwise hold every tick until the 2-day default.
    tags={"dagster/max_runtime": str(4 * 60 * 60)},
)

# Every other staging model whose raw table the inventory assigns to a loader
# other than Airbyte. For the dlt-fed ones, dbt_automation_sensor picks up the
# downstream models once these materialize, because dlt materializes the raw
# keys and so moves their data version. Nothing materializes the raw keys of the
# `loader: dagster` units (the edxorg code location writes edxorg/processed_data),
# so a rebuild of those staging models does not by itself re-trigger anything
# downstream.
#
# Registered only when the selection is non-empty: an empty model list would
# hand dbt an empty selector, which selects the whole project. The image copies
# the inventory in, and airbyte_inventory_drift already fails naming the path
# when it is missing.

dbt_manifest = json.loads(dbt_project.manifest_path.read_text())
# The staging of a dlt unit that sets `dlt.staging: after_load`, which
# dlt_staging_automation_sensor builds on the tick after each of its loads. An
# Airbyte unit's sync_and_stage job does the same after each sync, so without
# this a unit that moves to dlt drops from its load cadence to daily (MITx
# Online's app database loads every 6 hours).
staged_after_load_models = sorted(
    staging_models_reading(
        dbt_manifest,
        staged_after_load_raw_tables(inventory_units),
        excluded={*POSTHOG_STAGING_MODELS, *OCW_LEARN_MODELS},
    )
)
non_airbyte_tables = non_airbyte_raw_tables(inventory_units)
non_airbyte_staging_models = sorted(
    staging_models_reading(
        dbt_manifest,
        non_airbyte_tables,
        excluded={
            *POSTHOG_STAGING_MODELS,
            # Where ocw_learn_automation_sensor or dlt_staging_automation_sensor
            # builds one, a daily build here would rebuild it a second time for
            # the same load.
            *(
                (*OCW_LEARN_MODELS, *staged_after_load_models)
                if DBT_AUTOMATION_ENABLED
                else ()
            ),
        },
    )
)
non_airbyte_staging_schedules = (
    [
        (
            "non_airbyte_staging_daily",
            ScheduleDefinition(
                name="non_airbyte_staging_daily",
                job=define_asset_job(
                    name="non_airbyte_staging_job",
                    selection=dbt_job_target(
                        full_dbt_project, " ".join(non_airbyte_staging_models)
                    ),
                ),
                # After the cron-driven dlt ingests in data_loading (03:00 to
                # 04:30 UTC). The edxorg table loads and the course structure
                # assets are sensor-driven, so their staging can trail raw by up
                # to a day.
                cron_schedule="0 6 * * *",
                execution_timezone="UTC",
                default_status=DefaultScheduleStatus.RUNNING,
            ),
        )
    ]
    if non_airbyte_staging_models
    else []
)

# MIT Learn's warehouse-pull tasks read these views, and pointing them at QA
# (WAREHOUSE_CATALOG/WAREHOUSE_SCHEMA) is how a Cohort 1 source gets rehearsed
# before its cutover. Production builds them through dbt_automation_sensor (the
# OCW ones through ocw_learn_automation_sensor); QA
# has no automation, so without this ol_warehouse_qa_integrations stays empty.
# The same holds for the dimensional tables the b2b StarRocks views read, so the
# job builds those too.
#
# Selects the models tagged qa_scheduled with their upstream models: the Learn
# views whose every QA raw input exists, the dimensional tables the b2b
# StarRocks views read (_b2b_analytics__sources.yml), which have no other QA
# build, and ocw_external_resource_link_report. QA loads OCW Studio with dlt
# while the inventory's loader is Airbyte, so non_airbyte_staging_daily skips
# that unit and only the tag gets its staging built in QA. `ol-dbt validate`'s
# qa_branch_contract check fails a tagged model that reads more than one
# ingestion unit unless it declares every one of them in qa_branches and the
# committed QA observation shows them held, so a QA build is complete relative
# to QA's apps rather than a silently partial union. The
# YouTube, podcast, mitpe, mit_climate and oll views read public sources that
# QA's data_loading schedules load daily, so QA holds close to production's
# rows. Those schedules set no default status, so they run in QA because they
# were started in its UI. The OCW views read the production OCW live bucket,
# which ocw_content_ingest_daily_schedule sweeps in QA from 04:35 (started in
# QA's UI, since it defaults to STOPPED outside production), joined to QA
# ocw-studio's published sites, so they hold only the courses both publish.
# The Open edX content-file views (MITx Online, xPRO, OLL) read the openedx/s3
# tables QA's openedx location extracts and loads, the largest part of the
# build.
learn_integrations_qa_schedule = ScheduleDefinition(
    name="learn_integrations_qa_daily",
    job=define_asset_job(
        name="learn_integrations_qa_job",
        selection=learn_integrations_qa_target(full_dbt_project),
    ),
    # The QA sync_and_stage schedules run at 00:00 (QA renders no inventory
    # intervals, so every group takes the 24-hour default). The dlt loads these
    # views read land in QA from 03:00 (oll) to about 05:10 (YouTube), so a
    # 03:00 build left them a day behind their raw. 05:30 rather than 06:00:
    # qa_mirror_monthly_schedule drops and recreates the edX mirror tables this
    # selection reads at 06:00 on the 1st, and their staging models build in
    # the first minutes of the run.
    cron_schedule="30 5 * * *",
    execution_timezone="UTC",
    default_status=DefaultScheduleStatus.RUNNING,
)

DBT_ARTIFACTS_S3_PREFIX = os.environ.get(
    "DBT_ARTIFACTS_S3_PREFIX", "openmetadata/dbt-artifacts"
).rstrip("/")

starrocks = StarRocksResource(
    vault=vault,
    vault_mount_point=STARROCKS_VAULT_MOUNT,
    host=STARROCKS_HOST_MAP[DAGSTER_ENV],
    database="b2b_analytics",
    static_username="root" if STARROCKS_IS_LOCAL else None,
)

# Compaction and ANALYZE for iceberg_dbt_layer_maintenance, on the engine
# ICEBERG_MAINTENANCE_ENGINE names. The StarRocks catalog is derived from
# WAREHOUSE_ENV, the value that scopes the maintained schemas, so the two
# cannot name different warehouses.
iceberg_maintenance_engines = {
    "trino": TrinoMaintenanceResource(
        host=os.environ.get("DAGSTER_TRINO_HOST", trino_host_map[DAGSTER_ENV]),
        catalog=os.environ.get("DAGSTER_TRINO_CATALOG", trino_catalog_map[DAGSTER_ENV]),
        vault=vault,
        # Vault KV-v1 path whose secret contains "username" and "password" keys
        # for the Trino service account.  Falls back to DBT_TRINO_USERNAME /
        # DBT_TRINO_PASSWORD env vars when vault_path is empty (local dev).
        vault_path=os.environ.get("DAGSTER_TRINO_VAULT_PATH", ""),
    ),
    "starrocks": StarRocksIcebergMaintenanceResource(
        starrocks=starrocks,
        catalog=f"ol_data_lake_{WAREHOUSE_ENV}",
    ),
}

# Build resources dict, conditionally including airbyte
resources_dict = {
    "dbt": dbt_cli,
    "iceberg_maintenance_engine": iceberg_maintenance_engines[
        ICEBERG_MAINTENANCE_ENGINE
    ],
    "dbt_s3_artifacts": DbtS3ArtifactsResource(
        s3_bucket=os.environ.get("DBT_ARTIFACTS_S3_BUCKET", ""),
        s3_prefix=DBT_ARTIFACTS_S3_PREFIX,
    ),
    # The StarRocks target has its own manifest (the tag:starrocks models exist
    # only there) and OpenMetadata ingests it into a different database
    # service, so its artifacts are kept apart from the Trino ones. Nested
    # under the same prefix so the bucket policy that covers one covers both;
    # the Trino ingestion lists <prefix>/runs/ and never sees these.
    "starrocks_dbt_s3_artifacts": DbtS3ArtifactsResource(
        s3_bucket=os.environ.get("DBT_ARTIFACTS_S3_BUCKET", ""),
        s3_prefix=f"{DBT_ARTIFACTS_S3_PREFIX}/starrocks",
    ),
    "vault": vault,
    "superset_api": SupersetApiClientFactory(deployment="superset", vault=vault),
    "openmetadata_api": ApiClientFactory(
        deployment="openmetadata",
        client_class="OpenMetadataApiClient",
        mount_point="secret-data",
        config_path="pipelines/openmetadata-dagster-bot",
        vault=vault,
    ),
    "starrocks": starrocks,
    # Separate from "dbt" (pinned to DBT_TARGET) -- see dbt_starrocks.py.
    "starrocks_dbt": starrocks_dbt_cli,
}

if not SKIP_AIRBYTE:
    resources_dict["airbyte"] = airbyte_workspace

# The sensors and schedule these feed are registered in production only, so no
# other environment reads the mapping, and the default database names
# production's lake. The service and database are set per deployment so the
# mapping can follow the lake to its new OpenMetadata service; the database fills
# in for a StarRocks manifest, whose lake nodes name none.
openmetadata_table_fqns = (
    table_fqns_by_asset_key(
        *get_manifest_and_translator_from_dbt_assets([full_dbt_project])[:2],
        asset_keys=set(full_dbt_project.keys),
        service=os.environ.get("OPENMETADATA_LAKE_SERVICE", DEFAULT_LAKE_SERVICE),
        database=os.environ.get("OPENMETADATA_LAKE_DATABASE", DEFAULT_LAKE_DATABASE),
    )
    if DAGSTER_ENV == "production"
    else {}
)
# The load-side raw history guard (lakehouse.lib.history_load_guard): a check
# on each Airbyte-loaded raw table a live raw history snapshot reads. The
# sync_and_stage_* jobs select the checks on their group's assets, so it runs
# after every scheduled sync, and the snapshot waits for it to pass.
#
# A table the inventory gives another loader is left out even when a paused
# Airbyte connection still declares it: it has its unit's check instead
# (unit_history_load_guard_checks, built before the jobs).
history_load_guard_checks = build_history_load_guard_checks(
    guarded,
    {
        key: group
        for assets_def in airbyte_assets
        for key, group in assets_def.group_names_by_key.items()
        if key not in non_airbyte_load_group_by_key
    },
)

asset_check_openmetadata_sensor = build_asset_check_openmetadata_sensor(
    openmetadata_table_fqns
)
freshness_openmetadata_sensor = build_freshness_openmetadata_sensor(
    openmetadata_table_fqns
)
freshness_openmetadata_reconcile_schedule = (
    build_freshness_openmetadata_reconcile_schedule(openmetadata_table_fqns)
)

defs = Definitions(
    assets=with_failure_hooks(
        [
            *with_source_code_references([full_dbt_project]),
            *with_source_code_references([starrocks_dbt_assets]),
            *airbyte_assets,
            superset_assets,
            superset_starrocks_assets,
            iceberg_dbt_layer_maintenance,
            iceberg_raw_layer_maintenance,
            lake_orphan_sweep,
            iceberg_raw_orphan_files,
            iceberg_dbt_layer_orphan_files,
            refresh_starrocks_analytics_mvs,
            *airbyte_drift_assets,
            *qa_mirror_assets,
            *qa_observation_drift_assets,
        ]
    ),
    asset_checks=[
        *dimensional_schema_change_checks,
        # A plan check reports a broken declaration by raising, so it needs
        # the Sentry hook the assets get. AssetChecksDefinition subclasses
        # AssetsDefinition, so with_failure_hooks attaches it.
        *with_failure_hooks(qa_mirror_checks),
        # Runs dbt, so a failed invocation raises and needs the hook too.
        *with_failure_hooks(history_load_guard_checks),
        *with_failure_hooks(unit_history_load_guard_checks),
    ],
    resources=resources_dict,
    executor=executor_for_environment(
        DAGSTER_ENV, in_kubernetes="KUBERNETES_SERVICE_HOST" in os.environ
    ),
    sensors=[
        iceberg_snapshot_pointer_lag_sensor,
        *schedules_for_environment(
            [
                ("asset_check_openmetadata", asset_check_openmetadata_sensor),
                ("freshness_openmetadata", freshness_openmetadata_sensor),
            ]
        ),
        AutomationConditionSensorDefinition(
            "dbt_automation_sensor",
            minimum_interval_seconds=14400,  # 4 hours - reduced from 1 hour
            # Declared rather than left to the instance, which is how a QA code
            # location came to build the production warehouse unattended. This
            # only seeds the state on first deploy -- what enforces it is that
            # outside DBT_AUTOMATION_ENVIRONMENTS the assets carry no
            # AutomationCondition at all.
            default_status=(
                DefaultSensorStatus.RUNNING
                if DBT_AUTOMATION_ENABLED
                else DefaultSensorStatus.STOPPED
            ),
            target=dbt_automation_target(full_dbt_project),
        ),
        AutomationConditionSensorDefinition(
            "ocw_learn_automation_sensor",
            # Raw moves its data version on every ocw_content run, so staging is
            # requested on the next tick, and the models below it on the same
            # tick through any_deps_updated's will_be_requested: one dbt run per
            # load. A scoped load lands within a 5-minute poll plus 2-minute
            # settle of the publish, so a 1-minute tick adds little to that.
            minimum_interval_seconds=60,
            default_status=(
                DefaultSensorStatus.RUNNING
                if DBT_AUTOMATION_ENABLED
                else DefaultSensorStatus.STOPPED
            ),
            target=ocw_learn_target(full_dbt_project),
        ),
        *(
            [
                AutomationConditionSensorDefinition(
                    "dlt_staging_automation_sensor",
                    # Staging's condition fires on the raw table's
                    # materialization in data_loading, so a 5-minute tick puts
                    # staging within minutes of each load, as a sync_and_stage
                    # job does for an Airbyte unit. What reads staging waits for
                    # dbt_automation_sensor, as it does after a sync.
                    minimum_interval_seconds=300,
                    # Registered by the first unit's cutover change, whose
                    # recipe (INGESTION_INVENTORY_SPEC.md "10.5 The per-unit
                    # cutover recipe") compares the first dlt load before
                    # anything builds on it and starts this sensor at its last
                    # step. Seeded RUNNING it would build that unit's staging
                    # within minutes of the deploy's first load. Outside
                    # DBT_AUTOMATION_ENVIRONMENTS staging carries no condition,
                    # so a started sensor requests nothing there.
                    default_status=DefaultSensorStatus.STOPPED,
                    target=staging_after_load_target(
                        full_dbt_project, staged_after_load_models
                    ),
                )
            ]
            if staged_after_load_models
            else []
        ),
        *unit_history_load_guard_sensors,
    ],
    jobs=[
        *airbyte_asset_jobs,
        iceberg_snapshot_pointer_repair_job,
        dbt_docs_artifacts_job,
        dbt_source_freshness_job,
    ],
    # Registration is the gate. A `default_status` on one of these only seeds
    # the instance's instigator state on first deploy; a UI toggle overrides
    # it forever after, so whether a STOPPED one ticked in QA was instance
    # state nothing in this file had a say in. A
    # schedule this filter drops is not stopped, it is absent -- there is
    # nothing left to toggle. Note it also drops the job for the four that
    # build one inline; see scheduled_automation for what that does and does
    # not cost.
    schedules=schedules_for_environment(
        [
            *(("daily_sync_and_stage", s) for s in airbyte_update_schedules),
            ("iceberg_dbt_maintenance_nightly", iceberg_dbt_maintenance_schedule),
            ("iceberg_raw_maintenance_nightly", iceberg_raw_maintenance_schedule),
            ("lake_orphan_sweep_weekly", lake_orphan_sweep_schedule),
            ("iceberg_raw_orphan_files_weekly", iceberg_raw_orphan_files_schedule),
            (
                "iceberg_dbt_layer_orphan_files_weekly",
                iceberg_dbt_layer_orphan_files_schedule,
            ),
            ("dbt_docs_artifacts_daily", dbt_docs_artifacts_schedule),
            ("dbt_source_freshness_daily", dbt_source_freshness_schedule),
            ("b2b_analytics_starrocks_nightly", b2b_analytics_starrocks_schedule),
            *airbyte_drift_schedules,
            *qa_observation_drift_schedules,
            *qa_mirror_schedules,
            ("posthog_staging_hourly", posthog_staging_schedule),
            ("starrocks_parallel_build_daily", starrocks_parallel_build_schedule),
            *non_airbyte_staging_schedules,
            ("learn_integrations_qa_daily", learn_integrations_qa_schedule),
            (
                "freshness_openmetadata_reconcile_daily",
                freshness_openmetadata_reconcile_schedule,
            ),
        ]
    ),
)
