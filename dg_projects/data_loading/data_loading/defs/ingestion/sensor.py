"""Sensor for edxorg S3 ingest triggered by upstream asset materializations."""

import hashlib
import json

import dagster as dg
from ol_orchestrate.lib.constants import EDXORG_DB_TABLES

_EDXORG_S3_ASSET_KEYS = [
    dg.AssetKey(["ol_warehouse_raw_data", f"raw__edxorg__s3__tables__{t}"])
    for t in EDXORG_DB_TABLES
]

_EDXORG_UPSTREAM_ASSET_KEYS = [
    dg.AssetKey(["edxorg", "raw_data", "db_table", t]) for t in EDXORG_DB_TABLES
]

# Caps how many of the ~44 per-table edxorg_s3 ops run concurrently inside this
# job's single run pod. The pool="edxorg_s3" tag on each op (see assets.py)
# only throttles concurrency *across* runs via the instance-wide
# concurrency-slots API -- it does nothing to the *in-process* fan-out within
# one run, which is governed entirely by the multiprocess executor's own
# max_concurrent. Left unset, that defaults to multiprocessing.cpu_count()
# (the node's logical CPU count, not the pod's cgroup CPU limit), so every
# table -- including the multi-GB courseware_studentmodule table -- launched
# as a subprocess within ~150ms of each other and OOMKilled the pod almost
# immediately (confirmed in production logs 2026-07-23: repeated "Run has not
# completed but K8s job has no active pods" within ~2 minutes of each start,
# exhausting the daemon's 3 resume attempts twice in a row).
# Override per-launch via run config (execution.config.multiprocess.config.
# max_concurrent) to tune without a redeploy.
#
# The 4-way cap alone did NOT fix the OOMKill loop: production runs kept
# hitting "K8s job has no active pods" every ~20-40 minutes for over a day
# after that fix shipped (e.g. runs 9f452ffb, 762dc532, cc170add, and
# a859e9fb between 2026-07-23 20:13 and 2026-07-24 21:57), each burning all 3
# daemon resume attempts before failing outright -- confirming the pod's 8Gi
# default limit (see the `data_loading` code location in ol_infrastructure's
# dagster/__main__.py), not just fan-out, was the binding constraint. The
# `dagster-k8s/config` tag below raises the memory *limit for this job's run
# pod only* (see __main__.py's "Give more memory for processing edxorg
# archives" / "studentmodule loading to memory" comments for the same problem
# in the `edxorg` and `legacy_openedx` code locations) -- without inflating the
# baseline for the other, much smaller ingest jobs sharing this code location.
#
# 48Gi, up from 32Gi, and max_concurrent down from 4 to 2, sized against the
# batched loads rather than guessed. Each op loads at most `budget_bytes`
# (4 GiB) of source TSV at a time, and dlt's Iceberg writer materializes a
# whole load as one Arrow table: measured 2.70 GB peak for a 1.1 GB batch and
# 6.34 GB for 3.34 GB, about 0.9 GB + 1.6x the batch, so a full 4 GiB batch is
# ~7.8 GB. The binding case is a batch carrying the 14.5 GB export: on its own
# that is ~24 GB, and ~32 GB for the pair of ops. It can be larger, because the
# files sharing a batch's cursor second are exempt from the budget (see
# edxorg_files) -- 14.48 GB is the largest single second in
# courseware_studentmodule, which puts that batch near 31 GB and the pair near
# 39 GB, still inside 48Gi. At max_concurrent 4 the same case is ~54 GB, over
# the limit, which is why this is 2 and not 4.
#
# The limit is not a scheduling input: the pod requests 2Gi, so the scheduler
# places it as if it were small either way, and what 48Gi buys is a higher
# OOM-kill ceiling on a node that still looks empty. That is the same node
# pressure as ol-infrastructure #5183 (these workers starving the StarRocks
# frontends), which is the other reason to run two ops rather than four.
edxorg_s3_ingest_job = dg.define_asset_job(
    name="edxorg_s3_ingest_job",
    selection=dg.AssetSelection.keys(*_EDXORG_S3_ASSET_KEYS),
    executor_def=dg.multiprocess_executor.configured({"max_concurrent": 2}),
    # ephemeral-storage, because the reader downloads each TSV to a local temp
    # file before DuckDB parses it (see ol_dlt.sources.edxorg_s3._local_copy).
    # Two ops run concurrently and the largest export in the landing zone is
    # 14.5 GB, so the worst case is ~29 GB of downloads plus dlt's normalized
    # parquet (a 1.1 GB TSV normalizes to 244 MB). The limit stays at 96Gi so
    # raising max_concurrent back to 4 does not silently overrun it. Worker
    # nodes are m8i-flex.4xlarge with 500 GB root volumes.
    #
    # The limit buys a per-pod eviction at 96Gi instead of waiting for
    # node-level DiskPressure. It does not change who gets evicted: run workers
    # already carry PriorityClass dagster-run at value -100, and
    # ephemeral-storage eviction ranks pods over their requests first, so this
    # pod is the preferred victim either way. The request is what the scheduler
    # packs against, and it is deliberately below the worst case -- reserving
    # ~58Gi per run pod on a 4-node group that also runs the StarRocks
    # frontends is how these same workers starved FE out of the core nodegroup
    # for 5 days (ol-infrastructure #5183).
    tags={
        "dagster-k8s/config": {
            "container_config": {
                "resources": {
                    "requests": {"memory": "2Gi", "ephemeral-storage": "32Gi"},
                    "limits": {"memory": "48Gi", "ephemeral-storage": "96Gi"},
                }
            }
        }
    },
    description=(
        "Loads all edxorg database tables from S3 into the raw warehouse layer."
    ),
)

# Runs in these statuses haven't finished yet -- wait rather than deciding.
IN_FLIGHT_RUN_STATUSES = frozenset(
    {
        dg.DagsterRunStatus.QUEUED,
        dg.DagsterRunStatus.NOT_STARTED,
        dg.DagsterRunStatus.STARTING,
        dg.DagsterRunStatus.STARTED,
        dg.DagsterRunStatus.CANCELING,
    }
)

# Tags every launched run with the exact set of upstream materializations it
# was launched for. Querying runs by this tag (rather than relying on
# context.last_run_key, which reflects the sensor DAEMON's own tick-history
# bookkeeping) is what lets this sensor decide, from persisted run state
# alone, whether the run gating the current unconsumed batch succeeded,
# failed, or is still in flight -- and how many times that exact batch has
# already been attempted.
_BATCH_ID_TAG = "edxorg_s3/upstream_batch_id"


def _batch_id(new_records: dict[dg.AssetKey, dg.EventLogRecord]) -> str:
    """Return a deterministic, length-bounded id for a set of new materializations.

    The raw concatenation of every unconsumed asset key + storage_id can run
    to thousands of characters when many of the 44 monitored tables have new
    materializations in the same tick (all monitored tables materializing
    close together is exactly what happens on the very first successful
    backfill, since no full run has ever completed). Postgres run storage
    indexes ``run_tags(key, value)`` unconditionally (the dagster schema's
    ``mysql_length`` hint on that index only applies to MySQL), and Postgres's
    btree index has a hard ~2712-byte per-row limit -- a raw batch id that
    long would fail run creation outright instead of just being a long tag.
    Hashing to a fixed-length digest keeps this well under any such limit
    while remaining just as deterministic (same batch -> same id).
    """
    raw = "-".join(
        f"{key.to_user_string()}:{record.storage_id}"
        for key, record in sorted(
            new_records.items(), key=lambda kv: kv[0].to_user_string()
        )
    )
    return hashlib.sha256(raw.encode()).hexdigest()


def _attempts_for_batch(
    instance: dg.DagsterInstance, batch_id: str
) -> list[dg.RunRecord]:
    """Return every run previously launched for ``batch_id``, oldest first."""
    records = instance.get_run_records(dg.RunsFilter(tags={_BATCH_ID_TAG: batch_id}))
    return sorted(records, key=lambda r: r.create_timestamp)


def _consumed_storage_ids(cursor: str | None) -> dict[str, int]:
    """Parse the cursor: the storage id of the last ingested materialization per key.

    Keys are ``AssetKey.to_user_string()``. The multi_asset_sensor this sensor
    replaced keyed its cursor by ``str(AssetKey)``, so a cursor it left
    behind matches no key here and reads as nothing ingested yet. That first
    tick then launches an ingest, which loads only the files dlt's own
    ``modification_date`` cursor has not seen.
    """
    return json.loads(cursor) if cursor else {}


def _new_materializations(
    instance: dg.DagsterInstance, consumed: dict[str, int]
) -> dict[dg.AssetKey, dg.EventLogRecord]:
    """Return each upstream key's latest materialization the cursor has not passed."""
    new_records = {}
    for key in _EDXORG_UPSTREAM_ASSET_KEYS:
        records = instance.fetch_materializations(key, limit=1).records
        # A key absent from the cursor has never been ingested.
        if records and records[0].storage_id > consumed.get(key.to_user_string(), -1):
            new_records[key] = records[0]
    return new_records


@dg.sensor(
    job=edxorg_s3_ingest_job,
    minimum_interval_seconds=86400,
    name="edxorg_upstream_changes_sensor",
    description=(
        "Triggers edxorg S3 ingest when any upstream edxorg/raw_data/db_table/* "
        "asset is materialized. Polls at most once per day."
    ),
)
def edxorg_upstream_changes_sensor(
    context: dg.SensorEvaluationContext,
) -> dg.RunRequest | dg.SkipReason:
    """Trigger the edxorg S3 ingest job when upstream archive assets change.

    The cursor advances only once the run it gated is confirmed to have
    succeeded, never at launch time, so a failed or canceled run is retried on
    the next tick instead of waiting for the next upstream materialization.

    This is a plain sensor with its own cursor, not a multi_asset_sensor,
    because Dagster fails any multi_asset_sensor tick that returns a
    RunRequest without advancing the cursor. That check rejected every tick on
    which the multi_asset_sensor version requested a run, so it never launched
    one.

    Whether the current batch of unconsumed materializations has already been
    attempted, and with what outcome, comes from run records tagged with
    ``_BATCH_ID_TAG``, not from ``context.last_run_key``.
    """
    consumed = _consumed_storage_ids(context.cursor)
    new_records = _new_materializations(context.instance, consumed)
    if not new_records:
        return dg.SkipReason("No new upstream edxorg materializations since last check")

    # Any in-flight run of the job blocks a launch, not only one for this batch:
    # a materialization landing mid-run changes the batch id, and two runs that
    # start from the same dlt cursor append the same files twice. This also
    # covers a run of this job launched by hand, which carries no batch tag. A
    # materialization started from the asset graph runs as __ASSET_JOB and is
    # not covered.
    in_flight = context.instance.get_run_records(
        dg.RunsFilter(
            job_name=edxorg_s3_ingest_job.name,
            statuses=list(IN_FLIGHT_RUN_STATUSES),
        ),
        limit=1,
    )
    if in_flight:
        run = in_flight[0].dagster_run
        return dg.SkipReason(
            f"edxorg_s3_ingest_job run {run.run_id} is still {run.status.value}; "
            "waiting for it to finish."
        )

    batch_id = _batch_id(new_records)
    attempts = _attempts_for_batch(context.instance, batch_id)

    if attempts:
        latest_attempt = attempts[-1]
        status = latest_attempt.dagster_run.status
        if status == dg.DagsterRunStatus.SUCCESS:
            upstream_keys = {
                key.to_user_string() for key in _EDXORG_UPSTREAM_ASSET_KEYS
            }
            advanced = {k: v for k, v in consumed.items() if k in upstream_keys}
            advanced.update(
                {key.to_user_string(): r.storage_id for key, r in new_records.items()}
            )
            context.update_cursor(json.dumps(advanced, sort_keys=True))
            return dg.SkipReason(
                "Most recent edxorg_s3 ingest attempt for this batch succeeded"
            )
        context.log.warning(
            "edxorg_s3 ingest attempt %d for this batch (run_id=%s) finished "
            "with status %s; retrying with a fresh run_key.",
            len(attempts) - 1,
            latest_attempt.dagster_run.run_id,
            status.value,
        )
        # Cursor stays put: new_records remains "new" on the next tick too, so
        # a fresh attempt is requested below instead of waiting for more
        # upstream data.

    run_key = f"edxorg_s3_ingest__{batch_id}__attempt{len(attempts)}"
    return dg.RunRequest(run_key=run_key, tags={_BATCH_ID_TAG: batch_id})


defs = dg.Definitions(
    jobs=[edxorg_s3_ingest_job],
    sensors=[edxorg_upstream_changes_sensor],
)
