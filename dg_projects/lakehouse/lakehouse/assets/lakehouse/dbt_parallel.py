"""Nightly StarRocks build of the whole project for the production parallel run.

See :mod:`lakehouse.lib.parallel_build` for what the run is and where it writes.
An op job rather than assets: the asset graph stays the Trino build's until the
cutover, and nothing should materialize downstream of these tables.
"""

import json

import yaml
from dagster import Failure, OpExecutionContext, job, op
from dagster_dbt import DbtCliResource

from lakehouse.assets.lakehouse.dbt import DBT_REPO_DIR
from lakehouse.lib.dbt_environment import SKIP_UNIT_TESTS_ARGS
from lakehouse.lib.parallel_build import (
    PARALLEL_CATALOG,
    PARALLEL_TARGET,
    create_profile_schema_sql,
    missing_seeded_tables,
    parallel_build_vars,
    summarize_run_results,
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


def _tables_in(
    starrocks: StarRocksResource, databases: set[str], database: str
) -> set[str]:
    if database not in databases:
        return set()
    rows = starrocks.fetch(f"SHOW TABLES FROM `{PARALLEL_CATALOG}`.`{database}`")
    return {next(iter(row.values())) for row in rows}


@op(
    description=(
        "Build the dbt project on StarRocks into ol_warehouse_production_starrocks_* "
        "for the parallel run against the Trino build."
    )
)
def build_starrocks_parallel_warehouse(
    context: OpExecutionContext, starrocks: StarRocksResource
) -> None:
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
    with starrocks_credentials(starrocks):
        invocation = dbt.cli(
            ["build", *SKIP_UNIT_TESTS_ARGS, *parallel_build_vars()],
            raise_on_error=False,
        )
    invocation.wait()

    run_results_path = invocation.target_path / "run_results.json"
    if not run_results_path.exists():
        raise Failure(
            description="dbt exited before writing run_results.json; see the step log."
        )
    counts, failed = summarize_run_results(json.loads(run_results_path.read_text()))
    context.log.info("Parallel build results by status: %s", dict(counts))
    for line in failed[:MAX_LOGGED_FAILURES]:
        context.log.warning("Failed: %s", line)
    if failed:
        raise Failure(
            description=f"{len(failed)} nodes failed in the parallel build.",
            metadata={"counts": json.dumps(dict(counts))},
        )


@job(
    description=(
        "Build the whole dbt project on StarRocks into the parallel run's schemas, "
        "ol_warehouse_production_starrocks_<layer>."
    ),
    tags={"dagster/max_runtime": str(PARALLEL_BUILD_MAX_RUNTIME_SECONDS)},
)
def starrocks_parallel_build_job() -> None:
    build_starrocks_parallel_warehouse()
