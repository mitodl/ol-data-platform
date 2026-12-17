"""Nightly StarRocks build of the whole project for the production parallel run.

See :mod:`lakehouse.lib.parallel_build` for what the run is and where it writes.
An op job rather than assets: the asset graph stays the Trino build's until the
cutover, and nothing should materialize downstream of these tables.
"""

import json
from typing import Any

import yaml
from dagster import (
    Config,
    DagsterRunStatus,
    Failure,
    OpExecutionContext,
    RunsFilter,
    job,
    op,
)
from dagster_dbt import DbtCliInvocation, DbtCliResource
from pydantic import Field

from lakehouse.assets.lakehouse.dbt import DBT_REPO_DIR, dbt_project
from lakehouse.lib.dbt_environment import SKIP_UNIT_TESTS_ARGS
from lakehouse.lib.history_load_guard import allowed_delete_snapshots
from lakehouse.lib.parallel_build import (
    PARALLEL_CATALOG,
    PARALLEL_TARGET,
    PARTIAL_DELETE_TAG,
    PARTIAL_DELETE_UNKNOWN,
    create_profile_schema_sql,
    merge_retry_results,
    missing_seeded_tables,
    node_loss_retry,
    parallel_build_vars,
    partial_delete_models,
    partial_delete_tag,
    selection_args,
    summarize_run_results,
    uncleared_partial_deletes,
)
from lakehouse.lib.starrocks_dbt import starrocks_credentials
from lakehouse.resources.starrocks import StarRocksResource

# Lists the nodes that failed in the run's log, and no more of them than this.
MAX_LOGGED_FAILURES = 200

# The capacity build of 2026-12-11 took about 2 h for all but its slowest model
# with the heavy models excluded. Fails a run that hangs with its pod alive, and
# ends one before it can run into the next day's 00:00-08:00 UTC quiet window
# when it starts at its 13:00 tick.
PARALLEL_BUILD_MAX_RUNTIME_SECONDS = 10 * 60 * 60


class ParallelBuildConfig(Config):
    """Run config for one parallel build, never a default."""

    raw_history_allow_deletes: list[str] = Field(
        default_factory=list,
        description=(
            "Raw history snapshots (or their raw tables) whose delete guard this "
            "run lets through in the parallel _history schema, as for the "
            "canonical build's DbtBuildConfig. The parallel snapshots keep their "
            "own open keys, so a mass delete cleared for the canonical build "
            "fails here until a run passes it too."
        ),
    )
    previous_run_checked: bool = Field(
        default=False,
        description=(
            "Start although the last finished build may have left delete+insert "
            "models with deleted keys (its parallel_build/partial_delete_models "
            "run tag). Set it only after reseeding each one in SEEDED_MODELS "
            "from Trino and dropping each other one's parallel table "
            "(docs/STARROCKS_MIGRATION.md, the production parallel run)."
        ),
    )


def _previous_run_tag(context: OpExecutionContext) -> str | None:
    """Return the PARTIAL_DELETE_TAG of this job's last finished run.

    :returns: None when that run succeeded, or there is none.
    """
    runs = context.instance.get_runs(
        filters=RunsFilter(
            job_name=context.job_name,
            statuses=[
                DagsterRunStatus.SUCCESS,
                DagsterRunStatus.FAILURE,
                DagsterRunStatus.CANCELED,
            ],
        ),
        limit=1,
    )
    if not runs or runs[0].status == DagsterRunStatus.SUCCESS:
        return None
    return runs[0].tags.get(PARTIAL_DELETE_TAG)


def _tag_run(context: OpExecutionContext, value: str) -> None:
    context.instance.add_run_tags(context.run_id, {PARTIAL_DELETE_TAG: value})


def _tables_in(
    starrocks: StarRocksResource, databases: set[str], database: str
) -> set[str]:
    if database not in databases:
        return set()
    rows = starrocks.fetch(f"SHOW TABLES FROM `{PARALLEL_CATALOG}`.`{database}`")
    return {next(iter(row.values())) for row in rows}


def _retry_node_loss(  # noqa: PLR0913
    context: OpExecutionContext,
    dbt: DbtCliResource,
    starrocks: StarRocksResource,
    build_args: list[str],
    run_results: dict[str, Any],
    manifest_nodes: dict[str, dict[str, Any]],
) -> tuple[dict[str, Any], DbtCliInvocation] | None:
    """Build once more what failed on losing a StarRocks node (node_loss_retry).

    Only once: a CN lost again in the retry is not a passing disruption.

    :returns: the build's run_results with the retry's merged in, and the retry's
        invocation; None when nothing failed on losing a node.
    """
    select, exclude = node_loss_retry(run_results, manifest_nodes)
    if not select:
        return None
    context.log.warning(
        "Building again what failed on losing a StarRocks node: %s; excluding: %s",
        " ".join(select),
        " ".join(exclude) or "nothing",
    )
    with starrocks_credentials(starrocks):
        invocation = dbt.cli(
            ["build", *selection_args(select, exclude), *build_args],
            raise_on_error=False,
        )
    invocation.wait()
    retry_results_path = invocation.target_path / "run_results.json"
    if not retry_results_path.exists():
        raise Failure(
            description=(
                "dbt exited before writing the retry's run_results.json; "
                "see the step log."
            )
        )
    merged = merge_retry_results(
        run_results, json.loads(retry_results_path.read_text())
    )
    return merged, invocation


@op(
    description=(
        "Build the dbt project on StarRocks into ol_warehouse_production_starrocks_* "
        "for the parallel run against the Trino build."
    )
)
def build_starrocks_parallel_warehouse(
    context: OpExecutionContext,
    config: ParallelBuildConfig,
    starrocks: StarRocksResource,
) -> None:
    uncleared = uncleared_partial_deletes(_previous_run_tag(context))
    if uncleared and not config.previous_run_checked:
        # Carried forward, so a night this refuses doesn't clear it.
        _tag_run(context, uncleared)
        raise Failure(
            description=(
                "The last build may have left delete+insert models with keys "
                f"deleted and not reinserted ({uncleared}; 'unknown' means it "
                "stopped before dbt finished, so any of them). Reseed the seeded "
                "ones from Trino, drop the others' parallel tables, then run with "
                "previous_run_checked: true."
            ),
            metadata={"partial_delete_models": uncleared},
        )
    allow_deletes: list[str] = []
    if config.raw_history_allow_deletes:
        # Every snapshot is in the build, so resolve against all of them.
        nodes = json.loads(dbt_project.manifest_path.read_text())["nodes"].values()
        try:
            allow_deletes = allowed_delete_snapshots(
                config.raw_history_allow_deletes,
                [node for node in nodes if node["resource_type"] == "snapshot"],
            )
        except ValueError as error:
            raise Failure(description=str(error)) from error
        context.log.warning(
            "Letting raw_history_delete_guard pass this run's deletes for: %s",
            ", ".join(allow_deletes),
        )
    databases = {
        next(iter(row.values()))
        for row in starrocks.fetch(f"SHOW DATABASES FROM `{PARALLEL_CATALOG}`")
    }
    if missing := missing_seeded_tables(
        lambda database: _tables_in(starrocks, databases, database)
    ):
        raise Failure(
            description=(
                "The parallel schemas lack the tables seeded from the Trino build, "
                "so this build would rebuild them from raw in one query. Seed them "
                "first (docs/STARROCKS_MIGRATION.md, the parallel run)."
            ),
            metadata={"missing": ", ".join(missing)},
        )

    project_vars = yaml.safe_load((DBT_REPO_DIR / "dbt_project.yml").read_text())[
        "vars"
    ]
    starrocks.execute(
        create_profile_schema_sql(project_vars["iceberg_schema_location_roots"])
    )

    dbt = DbtCliResource(
        project_dir=str(DBT_REPO_DIR),
        profiles_dir=str(DBT_REPO_DIR),
        target=PARALLEL_TARGET,
    )
    _tag_run(context, PARTIAL_DELETE_UNKNOWN)
    build_args = [*SKIP_UNIT_TESTS_ARGS, *parallel_build_vars(allow_deletes)]
    with starrocks_credentials(starrocks):
        invocation = dbt.cli(["build", *build_args], raise_on_error=False)
    invocation.wait()

    run_results_path = invocation.target_path / "run_results.json"
    if not run_results_path.exists():
        raise Failure(
            description="dbt exited before writing run_results.json; see the step log."
        )
    run_results = json.loads(run_results_path.read_text())
    manifest_path = invocation.target_path / "manifest.json"
    if manifest_path.exists():
        manifest_nodes = json.loads(manifest_path.read_text())["nodes"]
        retry = _retry_node_loss(
            context, dbt, starrocks, build_args, run_results, manifest_nodes
        )
        if retry is not None:
            run_results, invocation = retry
        _tag_run(
            context,
            partial_delete_tag(partial_delete_models(run_results, manifest_nodes)),
        )
    counts, failed = summarize_run_results(run_results)
    context.log.info("Parallel build results by status: %s", dict(counts))
    for line in failed[:MAX_LOGGED_FAILURES]:
        context.log.warning("Failed: %s", line)
    if failed or not invocation.is_successful():
        raise Failure(
            description=(
                f"{len(failed)} nodes failed in the parallel build"
                + ("." if failed else ", and dbt exited non-zero; see the step log.")
            ),
            metadata={"counts": json.dumps(dict(counts))},
        )


@job(
    description=(
        "Build the whole dbt project on StarRocks into the parallel run's schemas, "
        "ol_warehouse_production_starrocks_<layer>."
    ),
    tags={
        "dagster/max_runtime": str(PARALLEL_BUILD_MAX_RUNTIME_SECONDS),
        # The instance retries a failed run 3 times (ol-infrastructure
        # dagster_instance.yaml run_retries). A build that leaves any node
        # failed would then run up to 4 times in a row, into the quiet window.
        # A missed night costs the rehearsal nothing.
        "dagster/max_retries": "0",
    },
)
def starrocks_parallel_build_job() -> None:
    build_starrocks_parallel_warehouse()
