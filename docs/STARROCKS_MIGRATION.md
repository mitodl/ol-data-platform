# Trino to StarRocks migration for dbt authors

The Starburst Galaxy agreement is not being renewed, so StarRocks will replace Trino
as the only query engine for the warehouse. The decision record is
[ol-infrastructure ADR 0012](https://github.com/mitodl/ol-infrastructure/blob/main/docs/adr/0012-trino-to-starrocks-cutover.md).
This note covers the parts of it that change how dbt models in `src/ol_dbt` are
written. The ADR is the source for the target state and the schedule. This note
does not restate either beyond what a model author needs.

## Where things stand

Trino on Starburst Galaxy still builds the production warehouse. Dagster's `dbt`
assets in the lakehouse code location run dbt-trino against the `production`
profile and write each layer as Iceberg tables (and Trino views) registered in AWS
Glue. In QA, Dagster builds on StarRocks instead: the `starrocks_qa_lake` profile
writes the canonical `ol_warehouse_qa_<layer>` schemas through the QA cluster, so
the QA runs (the staging models, and the `qa_scheduled` MIT Learn integration models
and b2b dimensional tables with their upstream)
surface StarRocks build failures before production moves. Nothing builds QA on
Trino any more.

StarRocks already runs in CI, QA and production, and several consumers read from it:
Superset, ol-analytics-api, MIT Learn's warehouse pull and the `b2b_analytics`
materialized views. It reads the lake through its Glue-backed Iceberg external
catalogs (`ol_data_lake_qa`, `ol_data_lake_production`). Besides the QA warehouse
above, it builds the `tag:starrocks` models (the `b2b_analytics` and
`b2b_learner_records` models) on a schedule in production, from the StarRocks-targeted
dbt assets in `dg_projects/lakehouse/lakehouse/assets/lakehouse/dbt_starrocks.py`.

Locally, `ol-dbt starrocks build --env dev` builds the layered warehouse into the
Iceberg catalog of the local-dev StarRocks cluster. See [LOCAL_LAKE.md](LOCAL_LAKE.md).

Against the QA or production lake, `--target starrocks_dev_qa` (with `--env qa`) or
`--target starrocks_dev_production` (with `--env production`) builds your own copy,
`ol_warehouse_<env>_<name>_<layer>`, as you: it logs in with your Keycloak identity,
under the StarRocks roles your groups give you, and names the copy after your Keycloak
username (your MIT username for a plain `@mit.edu` address, otherwise the whole address with other characters as `_` and the start of your Keycloak user id appended), since the StarRocks login need not be a name Glue accepts. Run it under `bin/starrocks-auth`, which logs you in and keeps the token file
fresh for the whole build:

```bash
bin/starrocks-auth --env qa --output exec -- \
    ol-dbt starrocks build --env qa --target starrocks_dev_qa --select +my_model
```

For a second copy, add a label: `--vars '{schema_label: zendesk}'` builds
`ol_warehouse_<env>_<name>_zendesk_<layer>`. A hand-picked `schema_suffix` is refused
on these targets. The name is a convention, not a permission: roles holding `db_admin`
can still write any database in the catalog.

Leave `--port-forward` off `starrocks-auth` here, because `ol-dbt starrocks` starts its
own. A login or label that makes a canonical schema name (e.g. `dimensional` or `raw`)
is refused. The canonical targets, `starrocks_qa_lake` and `starrocks_production_lake`,
log in with a Vault service account and
refuse a `schema_suffix` because their profiles drop it, and
`starrocks_production_lake` also refuses to run without `--allow-canonical-writes`.
So does `--env production` on its default `starrocks_production` target, which rebuilds
the `b2b_analytics` views ol-analytics-api serves, unless it runs with
`--vault-role readonly`.

## Decisions that affect models

The dbt-built layers stay Iceberg tables in Glue. StarRocks writes staging,
intermediate, dimensional, marts and reporting through the Glue external catalog
(dbt-starrocks `config(catalog=..., database=...)`), so pyiceberg and DuckDB can
still read every layer. Whether Trino can read StarRocks-written Iceberg tables,
which the production parallel run depends on, is not verified yet. StarRocks'
native `default_catalog` is only for serving materialized views such as
`b2b_analytics`. Glue also stays the write catalog
through the cutover. The Lakekeeper/Gravitino REST catalog is a separate project.

Views become tables. StarRocks cannot create a view in a Glue-type Iceberg catalog,
so the view-materialized models are being converted to tables for the cutover.
Don't add a new model with `materialized='view'` in a layer that lands in Glue.

Engine-specific SQL goes through a dispatched macro. A model must not call a
function whose name or semantics differ between Trino, StarRocks and DuckDB.
Use the macro in `src/ol_dbt/macros/` (most live in `cross_db_functions.sql`) that
dispatches through `adapter.dispatch('<name>', 'open_learning')`. If none exists,
add one with `starrocks__` and `duckdb__` implementations next to the Trino one.
In most of these macros the Trino body is `default__`. A few (e.g.
`json_query_string`, `date_parse`) define `trino__` and have `default__` call it.
[DBT_DIALECT_COMPATIBILITY.md](DBT_DIALECT_COMPATIBILITY.md) has the details.

dbt-starrocks 1.12 ships no `delete+insert` (or `merge`) strategy for external
catalogs, so the project implements `delete+insert` itself
(`macros/starrocks_incremental_delete_insert.sql`, #3189): a correlated DELETE on
`unique_key`, then an INSERT. DELETE works on Glue Iceberg through StarRocks and
writes position deletes. `INSERT OVERWRITE`
on Iceberg replaces only the partitions it writes and never truncates the table,
so don't use `insert_overwrite` expecting a full replace.

## Rebuilding the largest models from raw

The production StarRocks build continues the largest incremental models from the
tables Trino built. A full refresh of one of them from raw in a single query spills
to S3 and runs past `insert_timeout`, so a schema change or a data fix that needs a
rebuild runs it in pieces. Build into your own copy first
(`--target starrocks_dev_production`) and compare it with the canonical table before
rebuilding the canonical one. There is no rollback after that: a full refresh on
StarRocks drops the Iceberg table with `force`, which deletes its files
(`macros/starrocks_drop_relation.sql`), so the old table can't be restored. Raw is the
only source, and a failed range is recovered by running it again (except a
`tfact_problem_events` range whose DELETE committed, below). The copy's rebuild
is what shows raw can still produce the whole table (e.g. that none of its files sit
in an S3 archive tier, which reads as a 403) before the canonical one is dropped.

For a canonical rebuild, stop the model's scheduled builds on every engine until the
last range is done. After the first range the table holds only the events before its
bound, so a scheduled build would read everything after it in one query, which is
what the ranges avoid, and could commit to the table while a range writes it.
Readers of the model and its children see partial data until the last range.

The four tracking-log `user_activity` staging models rebuild in event-date ranges.
`time` is in their `unique_key`, so a range holds every copy of its keys, and ranges
are independent: a range after the first that fails can be built again on its own.
The first range is a `--full-refresh` with an upper bound only (rerunning it drops
the later ranges), the last has a lower bound only, and a build with no vars
afterwards returns the model to its watermark:

```bash
ol-dbt starrocks run ... --select stg__edxorg__s3__tracking_logs__user_activity \
    --full-refresh --vars '{tracking_log_reprocess_before: "2016-01-01"}'
ol-dbt starrocks run ... --select stg__edxorg__s3__tracking_logs__user_activity \
    --vars '{tracking_log_reprocess_from: "2016-01-01", tracking_log_reprocess_before: "2017-01-01"}'
# ... one run per range ...
ol-dbt starrocks run ... --select stg__edxorg__s3__tracking_logs__user_activity \
    --vars '{tracking_log_reprocess_from: "2025-01-01"}'
ol-dbt starrocks build ... --select stg__edxorg__s3__tracking_logs__user_activity
```

Use `run`, not `build`, for the ranges. `build` also runs the model's unit tests,
which would inherit the range vars and fail on the guards, and its data tests would
check a partial table. The final `build` with no vars runs both.

The MITx Online, xPRO and MITx Residential models still load new files, so add
`raw_load_id_before` to every range, set to the newest `_dlt_load_id` in raw when the
rebuild starts. The build with no vars then reads every load from there, including
late files whose events fall in a range already built. The bound leaves out raw rows
with a null `_dlt_load_id`, so check that the raw table has none first. Select one
model per invocation, because the vars apply to every model the run selects.

`stg__edxorg__s3__courseware_studentmodule` and `stg__edxorg__s3__program_learner_report`
rebuild in dlt load-id ranges with `raw_load_id_before` and `raw_load_id_from`, as
`macros/dlt_load_id_window.sql` describes. Unlike event-date ranges, these merge with
the rows stored before them, so they run in load order and a failed one is rerun
before the next.

The three `stg__*__openedx__courseware_studentmodulehistoryextended` models rebuild
in `id` ranges with `studentmodulehistory_reprocess_before_id` and
`studentmodulehistory_reprocess_from_id`, in the same shape as the tracking-log
ranges: a `--full-refresh` with an upper bound, then incremental runs with both
bounds, the last with a lower bound only, then a build with no vars. `id` is the
key the model deduplicates on, so ranges are independent, and every range also
reads MITx Residential's older `courseware_studentmodulehistory` table, which an
incremental build otherwise skips. Pick the bounds from `min(id)` and `max(id)` of
the raw tables.

`tfact_problem_events` reads the four tracking-log models and
`tfact_studentmodule_problems`, which reads the studentmodulehistoryextended models.
Rebuild in that order: the staging models, then `tfact_studentmodule_problems` (a
plain `--full-refresh`; it built in one query in 1,789 s on production StarRocks on
2026-12-11), then `tfact_problem_events`. Its ranges are event times: a
`--full-refresh` with `problem_events_reprocess_before`, then incremental runs with
later bounds, each reading every platform's events between its stored maximum and
the bound. The model's own incremental merge joins an attempt's rows across ranges,
so the ranges run in date order. A failed range can be rerun only if its DELETE
didn't commit. delete+insert commits the DELETE and the INSERT separately
(`macros/starrocks_incremental_delete_insert.sql`), and the DELETE also removes the
stored rows a range carries into its batch (the stored row of each attempt it
touches, and rows whose `user_fk` it repairs). Most sit below the watermark, so a
rerun doesn't read them again. If dbt's log shows the INSERT failing, start over
from the first range's `--full-refresh`. Bound the last range far in the future
(`"2100-01-01"`), so it also reads events stamped after today; the build with no
vars that follows returns the MITx Online, xPRO and Residential sources to their
load-id watermark. Keep the tracking-log models' builds
stopped until then too: a row they stage during the ranges with an event time below
the watermark is read afterwards only if its load falls within that build's 3-hour
lookback.

```bash
ol-dbt starrocks run ... --select tfact_problem_events \
    --full-refresh --vars '{problem_events_reprocess_before: "2016-01-01"}'
ol-dbt starrocks run ... --select tfact_problem_events \
    --vars '{problem_events_reprocess_before: "2018-01-01"}'
# ... one run per range ...
ol-dbt starrocks run ... --select tfact_problem_events \
    --vars '{problem_events_reprocess_before: "2100-01-01"}'
ol-dbt starrocks build ... --select tfact_problem_events
```

The ranged table matches a full refresh except for one case, which the nightly
incremental build has too. An attempt can have a studentmodule save on each side
of a bound, with the earlier save also earlier than the attempt's tracking-log
event. The range before the bound stores that earlier save, the next range
replaces it with the later save, and the tracking-log event, being below the
watermark by then, is never read again. A full refresh keeps the tracking-log
event. Open edX logs the event before it writes the save, so expect this to be
rare. It hasn't been counted.

## The production parallel run

Before any production consumer moves, the StarRocks build has to produce what the
Trino build produces, table by table, on production data. The production lakehouse
code location builds the whole project on StarRocks every day at 13:00 UTC
(`starrocks_parallel_build_job`, schedule `starrocks_parallel_build_daily`). It writes
`ol_warehouse_production_starrocks_<layer>` beside the canonical schemas, through the
`starrocks_production_parallel` target, with the same Vault login the canonical
StarRocks build will use. It reads the canonical raw schema and the canonical
tables Dagster assets write (the `dagster_source_schema` var). It applies no
per-model grants, so of the consumer roles only those granted the whole catalog
(e.g. `ol_data_engineer`) can read these tables. The schedule starts STOPPED.

A run that leaves any node failed fails, and is not retried (`dagster/max_retries`
is 0 on the job), so it can't run into the 00:00-08:00 UTC quiet window. Inside the
run, the nodes that failed because a StarRocks CN went away under them
(`NODE_LOSS_ERRORS` in `lakehouse.lib.parallel_build`) are built once more with
their descendants, after the rest of the build. Failed `delete+insert` models are
left out of that retry (see the partial-delete guard below). On 2026-12-16 Karpenter
replaced drifted CN nodes during the 13:00 build, so the production `starrocks-cn`
NodePool holds drift and emptiness from 12:00 to 19:00 UTC as well as 00:00-08:00
(ol-infrastructure, `build_windows` in `substructure/aws/eks`). A run is
skipped while the schedule's last run is in flight; a run launched by hand doesn't
count, so don't launch one near 13:00. A loader cutover that trips
`raw_history_delete_guard` in the parallel `_history` schema is cleared the same way
as in the canonical build, with `raw_history_allow_deletes` in the run config.

The ten models in `SEEDED_MODELS` (`lakehouse.lib.parallel_build`) can't build from
raw in one query, so the cutover continues them from the tables Trino built, and the
parallel run does the same: each is copied into the parallel schema once, before the
first build. The job refuses to start while any is missing. To seed one:

1. Create its layer's database from StarRocks, with a location, so Glue and Iceberg
   can both load it:
   `CREATE DATABASE IF NOT EXISTS ol_data_lake_production.ol_warehouse_production_starrocks_<layer> PROPERTIES ("location" = "s3://ol-data-lake-staging-production/processed/ol_warehouse_production_starrocks_<layer>")`.
2. Copy the canonical table from Galaxy with a Trino CTAS that keeps its partitioning
   (read it from `SHOW CREATE TABLE`):
   `CREATE TABLE ol_data_lake_production.ol_warehouse_production_starrocks_<layer>.<model> WITH (format = 'PARQUET', partitioning = ARRAY[...]) AS SELECT * FROM ol_data_lake_production.ol_warehouse_production_<layer>.<model>`.

From the first build on, each continues incrementally on StarRocks, which is how
these models were validated on 2026-11-19 (MITx Online, residential MITx and edX.org
tracking logs and residential studentmodulehistoryextended).
`tfact_problem_events` ran out of CN memory in that check, which #3451 addressed.

A `delete+insert` model's DELETE and INSERT are two Iceberg commits
(`macros/starrocks_incremental_delete_insert.sql`), so a build that fails between
them leaves that model's reprocessed keys deleted, and the next run doesn't always
select them again (`tfact_problem_events`'s watermark is its newest stored event, so
deleted events older than that are never reprocessed). The job records the
`delete+insert` models that failed in the run's `parallel_build/partial_delete_models`
tag, and refuses every later run until they are cleared. The tag is `unknown` when
the build stopped before dbt finished; the step log shows which `delete+insert` models
had started. The run pod is pinned to on-demand nodes, but a pod can still die, and
Dagster then resumes the run under the same id. A resumed run whose earlier attempt
had started dbt and not recorded a clean finish fails at once instead of building over
the gap, whatever its `previous_run_checked` says. The flag has no effect on a run
re-executed from the UI either, because that copies its parent's config. To clear them:

1. Reseed each listed model that is in `SEEDED_MODELS`: drop its parallel table and
   copy it from Galaxy again (step 2 above).
2. Drop each other listed model's parallel table, so the next build creates it in
   full.
3. Launch a new run of the job, not a re-execution, with `previous_run_checked: true`
   in the op config.

The raw history snapshots (`_history`) and the dimensional snapshots start their
history at the first parallel run, so they won't match Trino's, which goes back
further. Compare their current rows (`dbt_valid_to is null`) instead.

## Switching the production build keeps the Trino-built tables

At the cutover, `DBT_TARGET_MAP["production"]` (`lakehouse.lib.dbt_environment`) moves
from `production` to `starrocks_production_lake`, which writes the same
`ol_warehouse_production_<layer>` tables the Trino build wrote. Incremental models and
snapshots continue from the rows already there. Don't copy or rename the
`ol_warehouse_production_starrocks_<layer>` tables over them, and don't run the first
StarRocks build with `--full-refresh`. These tables hold rows no source can give back:

- Every table in `ol_warehouse_production_history`. On 2026-12-31, 85 of the 176 raw
  history snapshots had more closed versions than their parallel copies, 4,016,917 in
  total. `int__mitxonline__ecommerce_discount` reads 23,861 deleted discounts from
  there. The `airbyte_archive__*` tables are one-time copies that no build recreates.
- `snapshot_mitxonline_b2b_userb2bcontract`, `snapshot_mitxonline_b2b_userorganization`
  and `snapshot_bridge_concept_relation` in `ol_warehouse_production_dimensional`.
- `dim_product`, `dim_course` and `dim_course_run`, which keep earlier versions and
  records since deleted at the source. Only the Trino-built `dim_product` still has MITx
  Online products 1405, 1504 and 1578, and 614 fulfilled orders are for two of them (1405
  and 1578). On the production targets these three tables ignore `--full-refresh` (macro
  `full_refresh_unless_production`), so a new column stays null in existing rows until it is backfilled, and a change to the
  key inputs of `dim_program` or `dim_platform` needs the keys stored in `dim_product`
  and `dim_course_run` rewritten by hand.
- The models in `SEEDED_MODELS`, which can be rebuilt from raw, but only in pieces
  ("Rebuilding the largest models from raw", above).

The other incremental models may also hold rows whose source record is gone. That hasn't
been checked, so compare one with its sources before fully refreshing it.

StarRocks continued the Trino-built history correctly in a test on 2026-12-31. It ran on
copies of 17 of these tables (the three dimensions, the two B2B snapshots and 12 raw
history snapshots) that kept Trino's column types: `timestamptz` where StarRocks creates
`timestamp`, and `double` where raw is now `decimal`. The first build added only new and
changed records, the second added none, and no earlier version was lost or altered.
`snapshot_bridge_concept_relation` and the other raw history snapshots weren't in the test.

After the first StarRocks production build, before any consumer relies on it:

1. In the build log, check the `closing N version(s), inserting N version(s)` line of each
   snapshot. Counts near the table's size mean every row got a new version.
2. Check that `dim_product` still has MITx Online products 1405, 1504 and 1578, and that
   `dim_discount` still has its rows with `is_deleted_at_source`.
3. Check that the fulfilled orders for products 1405 and 1578 still have a `product_fk` in
   `tfact_order` and `is_paid` true in `tfact_enrollment_order`.

## Trino stays the production engine until M3

Until production consumers move and the Trino build is disabled, every model change
still has to build on Trino. A layered model that works only on StarRocks breaks
the production build. (StarRocks-only serving models opt out the way
`b2b_analytics` does in `dbt_project.yml`, with
`+enabled: "{{ target.type == 'starrocks' }}"` and `+tags: ["starrocks"]`.)
The milestones, using the ADR's 2027-02-28 contract-end column:

- M1, 2026-10-31: full warehouse green on QA StarRocks.
- M2, 2026-11-30: production parallel run, QA consumers repointed.
- M3, 2027-01-15: all production consumers on StarRocks, Trino build disabled.
- M4, 2027-02-13: Galaxy access revoked and its credentials removed.

If the contract turns out to end 2027-01-31, M3 and M4 move earlier. The ADR
has both columns.

After M4 the Trino profiles in `profiles.yml` (`qa`, `production`, `dev_qa`,
`dev_production`) and `ol-dbt local cleanup` stop working.
