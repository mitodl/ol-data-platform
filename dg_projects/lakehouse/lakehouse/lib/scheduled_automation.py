"""Which environments may register each cron schedule in this code location.

The companion to ``DBT_AUTOMATION_ENVIRONMENTS`` in
:mod:`lakehouse.lib.dbt_environment`, covering the path that declaration
deliberately excluded. Between them, every unattended run this code location can
start is now declared in the repo, and both are opt-in for the same reason: the
omitted answer is "does not run", which is the safe one.

Why a second mechanism rather than one flag
-------------------------------------------
``DBT_AUTOMATION_ENVIRONMENTS`` enforces itself by withholding the
``AutomationCondition`` from the assets, so a sensor someone starts by hand
evaluates to nothing. A
``ScheduleDefinition`` has no equivalent inner switch: ``default_status`` only
seeds the instance's instigator state on first deploy, and any later UI toggle
wins forever. So the enforcing move here is *registration* -- a schedule left out
of ``Definitions.schedules`` is not stopped, it is absent, and nothing in the
Dagster UI can start it. Dagster synthesizes sensors it was not given
(``get_default_automation_condition_sensor``) but never schedules, so omission is
final in a way that stopping is not.

That difference is also why this is not one boolean shared with the dbt map.
Not all of these schedules run dbt; the iceberg maintenance pair rewrites
Iceberg metadata, and the Airbyte drift check only reads. "May dbt
materialize itself here" is the wrong question to ask of those, and answering it
for them would have hidden the more interesting one.

What is and is not known to have fired
-------------------------------------
No schedule is. QA's artifacts bucket holds 13 ``docs generate`` results, every
one ``args.target = "production"`` (the newest, 2026-07-01, is 5.2 MB over 4370
nodes, filed under the prefix QA's OpenMetadata reads -- so QA metadata was
describing production). Those are launches of ``dbt_docs_artifacts_job``, NOT
ticks of ``dbt_docs_artifacts_daily``: they land between 18:56 and 23:47 UTC,
and twice in a day on 2026-05-11 and 2026-05-21, which fits neither its
``0 4 * * *`` cron nor any daily one. The job stays registered in every
environment, so this module does not close that path -- #2508 already did, by
fixing the target it ran against.

What this closes is the path nobody can see. A schedule toggled on in the UI
ticks by itself, indefinitely, and until now the repo had no say in whether it
could. Same argument ``DBT_AUTOMATION_ENVIRONMENTS`` makes about the sensor:
nothing said these were allowed to run in QA, and that they apparently did not
was luck.

Why it is per schedule rather than per environment
--------------------------------------------------
Because the schedules disagree. ``daily_sync_and_stage_*`` is the ingestion path
QA needs *more* of -- RFC 12711 step 8 revives it -- while a QA tick of
``airbyte_inventory_drift_daily`` would compare the production inventory with
the QA workspace and report every connection missing. A single
per-environment switch would have to be wrong about one of them.

What omission also takes with it
--------------------------------
Most of these build their job inline with ``define_asset_job`` inside the
``ScheduleDefinition``, so dropping the schedule drops that job from the code
location too -- e.g. ``iceberg_dbt_maintenance_job`` is not manually launchable
outside production, and ``learn_integrations_qa_job`` exists only in QA. Their
ASSETS stay registered everywhere and can still be materialized by hand from the
asset graph, so nothing
becomes unreachable; only the pre-built job disappears. ``dbt_docs_artifacts_daily`` is
the exception -- its job is registered separately in ``jobs`` and is unaffected.

Adding a schedule
-----------------
Add its id below. There is no fallback, and that is the whole point: a new
``ScheduleDefinition`` handed to :func:`schedules_for_environment` without an
entry raises at import, in every environment, rather than quietly inheriting a
default someone would then have to discover from instance state.
"""

from collections.abc import Iterable, Mapping

from ol_orchestrate.lib.constants import DAGSTER_ENV, VALID_DAGSTER_ENVS

# Keys are schedule ids, not necessarily schedule names: the sync_and_stage
# family is generated one-per-Airbyte-connection-group from the LIVE workspace,
# so its members' names are not knowable from the repo. Its id names the family.
#
# The entries this map was introduced with matched observed intent, so
# registering it was not meant to change behaviour anywhere. Its value is
# that the answer now lives in the repo: before this, whether any of these ran
# in QA was instance state nothing here could see, and one of them had been
# running against the wrong warehouse for months without leaving a trace in the
# repo that it was even allowed to.
SCHEDULE_ENVIRONMENTS: Mapping[str, frozenset[str]] = {
    # Airbyte sync plus the dbt staging models at depth=1, one schedule per
    # connection group. QA as well as production: this is ingestion, and a QA
    # lake that is never fed is the problem RFC 12711 exists to fix. Harmless in
    # dev/ci, where SKIP_AIRBYTE leaves the workspace empty and the loop that
    # builds these produces nothing to register.
    #
    # Note this reaches less far than it did before the automation declaration:
    # the downstream handoff it was written for is severed outside
    # DBT_AUTOMATION_ENVIRONMENTS, so a QA run of one of these builds staging
    # and stops. Intended -- step 8 adds `qa` to DBT_AUTOMATION_ENVIRONMENTS
    # once the QA lake can actually fill the models.
    "daily_sync_and_stage": frozenset({"qa", "production"}),
    # Both rewrite Iceberg metadata -- expire snapshots, compact manifests.
    # They resolve through trino_host_map/trino_catalog_map, which have always
    # been environment-correct, so unlike the dbt schedules these were never
    # misrouted. Never dev: it maps to the PRODUCTION catalog, so a tick on a
    # laptop would expire production's snapshots. That is why "off in dev" is
    # not merely tidiness here.
    #
    # The dbt layer stays production-only: expiring snapshots under QA dbt
    # layers that step 8 is still rebuilding would fight it rather than help.
    # The raw layer runs in QA too: nothing else trims the snapshots QA's own
    # raw loads leave behind.
    "iceberg_dbt_maintenance_nightly": frozenset({"production"}),
    "iceberg_raw_maintenance_nightly": frozenset({"qa", "production"}),
    # Deletes table directories no Glue table references, or only reports them
    # where the asset's LAKE_ORPHAN_SWEEP_DELETE_ENVIRONMENTS leaves the
    # environment out. It deletes in QA, where its first delete (2026-10-18)
    # verified clean, and in production since its first report there
    # (2026-10-25) was read.
    # Never dev: it resolves to the production warehouse.
    "lake_orphan_sweep_weekly": frozenset({"qa", "production"}),
    # Lists every raw Iceberg table's directory and compares it with what the
    # table's metadata still reaches. This entry only decides where the
    # schedule runs. Whether a run deletes is decided separately, by
    # ICEBERG_ORPHAN_FILES_DELETE_ENVIRONMENTS in iceberg_orphan_files.py
    # (today QA and production). Production from the start, unlike the sweep:
    # raw snapshot expiry ran there first, so that is where most of the files
    # it strands are. Never dev: it resolves to the production warehouse.
    "iceberg_raw_orphan_files_weekly": frozenset({"qa", "production"}),
    # The same pass over the dbt-layer databases. Whether a run deletes is
    # decided by ICEBERG_DBT_LAYER_ORPHAN_FILES_DELETE_ENVIRONMENTS (today QA
    # and production). Never dev.
    "iceberg_dbt_layer_orphan_files_weekly": frozenset({"qa", "production"}),
    # `dbt docs generate` for OpenMetadata. Its JOB is the one that ran from QA
    # against production (see above), until #2508 fixed its target. A QA launch
    # now describes QA: run 9a0d644c (2026-12-09) uploaded a manifest of
    # ol_warehouse_qa_* schemas. QA's OpenMetadata takes descriptions, owners
    # and tiers for its Data Lake service from this upload, and with hand
    # launches as the only writer it went from 2026-08-28 to 2026-12-09
    # without one.
    "dbt_docs_artifacts_daily": frozenset({"qa", "production"}),
    # `dbt source freshness`, publishing sources.json for OpenMetadata.
    # Production-only. Since #2508 a QA run would report QA's raw sources;
    # whether QA's OpenMetadata should carry that is not decided here. Its job
    # is registered in `jobs` in every environment, as the docs job is, so a
    # deliberate run elsewhere stays possible.
    "dbt_source_freshness_daily": frozenset({"production"}),
    # The only execution path for the PostHog staging model: it is fed by a dlt
    # source, so no sync_and_stage_* job covers it, and the automation sensor
    # target subtracts the staging group it belongs to. Production only, because
    # the source reads the production landing zone and no QA PostHog raw table
    # exists to build from.
    "posthog_staging_hourly": frozenset({"production"}),
    "starrocks_parallel_build_daily": frozenset({"production"}),
    # The same gap for every other staging model whose raw table has a
    # non-Airbyte loader (see lakehouse.lib.non_airbyte_staging). Production
    # only: most of these units are `qa: omit` or `qa: mirror` in the inventory,
    # so QA has no raw table of its own to build from, and building staging in
    # QA is RFC 12711 step 8's call.
    "non_airbyte_staging_daily": frozenset({"production"}),
    # Builds the tag:starrocks models, then refreshes their downstream MVs.
    # QA too, since learn_integrations_qa_daily builds the dimensional tables
    # the views read (they are tagged qa_scheduled). The job leaves out the
    # views whose base tables QA does not build (STARROCKS_ABSENT_SOURCES in
    # dbt_environment.py), and the base-table check fails a run that would
    # otherwise read a missing one.
    "b2b_analytics_starrocks_nightly": frozenset({"qa", "production"}),
    # Reads the ingestion inventory and compares it to the live Airbyte
    # workspace. Production-only because the comparison is not
    # environment-aware and the inventory describes production.
    #
    # `airbyte_host_map` in definitions.py points qa (and dev/ci) at
    # api-airbyte-qa and production at api-airbyte -- separate workspaces, not
    # one shared one. `check_drift` takes a single snapshot and compares EVERY
    # declared connection against it; `_declared_connections` flattens all units
    # with no environment filter, and nothing in that path reads the rendered
    # `environment` field. So a QA tick would check the production inventory
    # against the QA workspace and report essentially every declaration missing
    # -- a page's worth of false ERRORs, not a duplicate report.
    #
    # THIS IS THE CONSTRAINT TO REVISIT, not the environment set: if a QA
    # inventory is ever added, widening this entry is not enough on its own.
    # check_drift needs to filter declarations by environment first, or QA will
    # compare the union against one host and be wrong in the other direction.
    #
    # Note this is narrower than `daily_sync_and_stage` above, which is qa as
    # well as production. That one is ingestion, which RFC 12711 wants running
    # in QA; this is a report, and it can only describe one workspace.
    "airbyte_inventory_drift_daily": frozenset({"production"}),
    # The dbt models tagged qa_scheduled (MIT Learn integrations views QA has
    # every raw input for, the dimensional tables the b2b views read, and the
    # OCW external resource link report), plus
    # their upstream. QA only: production builds
    # them through the automation sensor. The one dbt schedule QA runs, and an
    # exception to "QA does not build" that holds only because none of its
    # models is a cross-source union QA is not shown to hold, which ol-dbt
    # validate enforces on the tag against the committed QA observation.
    "learn_integrations_qa_daily": frozenset({"qa"}),
    # A sensor, not a schedule, gated here for the same reason. It writes check
    # results to OpenMetadata on tables named from the production manifest, and
    # definitions.py maps no tables in other environments.
    "asset_check_openmetadata": frozenset({"production"}),
    # Its freshness twin, for the same reason.
    "freshness_openmetadata": frozenset({"production"}),
    # Creates the freshness test cases that sensor could not, on the same
    # production tables.
    "freshness_openmetadata_reconcile_daily": frozenset({"production"}),
    # Compares QA raw with the committed qa_observation.json and fails when
    # the file is wrong about which tables hold rows. QA only: it reads
    # ol_warehouse_qa_raw, and its asset is registered nowhere else.
    "qa_observation_drift_daily": frozenset({"qa"}),
    # Refresh every QA mirror, and plan every mirror's copy without running it.
    # Production only: the mirror reads production and writes QA, and its
    # assets are registered nowhere else. Monthly sits well inside every unit's
    # mirror_max_age_days, and the daily plan catches a production schema
    # change between refreshes (QA_DATA_TOPOLOGY_SPEC.md §1).
    "qa_mirror_monthly": frozenset({"production"}),
    "qa_mirror_plan_daily": frozenset({"production"}),
}

_UNDECLARED_ENVIRONMENTS = {
    schedule_id: sorted(environments - set(VALID_DAGSTER_ENVS))
    for schedule_id, environments in SCHEDULE_ENVIRONMENTS.items()
    if environments - set(VALID_DAGSTER_ENVS)
}
if _UNDECLARED_ENVIRONMENTS:
    # A typo'd environment name here fails open -- the schedule simply never
    # registers anywhere, which looks exactly like a deliberate decision to
    # disable it. Caught at import instead.
    msg = (
        f"SCHEDULE_ENVIRONMENTS names environments that do not exist: "
        f"{_UNDECLARED_ENVIRONMENTS}. Known environments: "
        f"{sorted(VALID_DAGSTER_ENVS)}."
    )
    raise ValueError(msg)


def schedules_for_environment[T](
    candidates: Iterable[tuple[str, T]], *, environment: str = DAGSTER_ENV
) -> list[T]:
    """Keep the schedules *environment* is declared to run, drop the rest.

    *candidates* pairs each schedule with its id in
    :data:`SCHEDULE_ENVIRONMENTS`. The id is passed rather than read off the
    schedule because the sync_and_stage family's names are generated from the
    live Airbyte workspace and so cannot be enumerated here.

    Raises KeyError for an id with no entry, which is the same no-fallback rule
    :func:`lakehouse.lib.dbt_environment.resolve_for_environment` applies to
    environments.
    """
    kept = []
    for schedule_id, schedule in candidates:
        try:
            environments = SCHEDULE_ENVIRONMENTS[schedule_id]
        except KeyError:
            msg = (
                f"No environments declared for schedule {schedule_id!r} "
                f"(known: {sorted(SCHEDULE_ENVIRONMENTS)}). Add an explicit "
                f"entry to SCHEDULE_ENVIRONMENTS -- defaulting here would let a "
                f"new schedule start itself in an environment nobody chose."
            )
            raise KeyError(msg) from None
        if environment in environments:
            kept.append(schedule)
    return kept
