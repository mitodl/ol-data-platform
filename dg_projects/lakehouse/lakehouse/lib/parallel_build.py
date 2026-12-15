"""The StarRocks half of the production parallel run (ol-infrastructure ADR 0012, M2).

Until the cutover, Trino builds the canonical ol_warehouse_production_<layer>
schemas. This builds the same project on StarRocks into
ol_warehouse_production_starrocks_<layer>, so the two can be diffed table by table
before any consumer moves. Kept apart from the asset graph: these tables are a
rehearsal, and nothing downstream should materialize from them.

Lives in ``lakehouse.lib`` so it can be tested without a parsed manifest.
"""

import json
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from typing import Any

PARALLEL_TARGET = "starrocks_production_parallel"
PARALLEL_CATALOG = "ol_data_lake_production"
CANONICAL_SCHEMA = "ol_warehouse_production"
PARALLEL_SCHEMA_SUFFIX = "starrocks"
PARALLEL_SCHEMA = f"{CANONICAL_SCHEMA}_{PARALLEL_SCHEMA_SUFFIX}"

# The incremental models too large to build from raw in one query (see
# docs/STARROCKS_MIGRATION.md, "Rebuilding the largest models from raw"). The
# cutover continues them from the tables Trino built, and so does the parallel
# run: each is copied into the parallel schema once, before the first build.
# Building one that is absent would start a from-scratch full build, which filled
# every CN's spill disk on 2026-12-03.
SEEDED_MODELS: Mapping[str, tuple[str, ...]] = {
    "staging": (
        "stg__edxorg__s3__tracking_logs__user_activity",
        "stg__mitxonline__openedx__tracking_logs__user_activity",
        "stg__mitxpro__openedx__tracking_logs__user_activity",
        "stg__mitxresidential__openedx__tracking_logs__user_activity",
        "stg__edxorg__s3__courseware_studentmodule",
        "stg__edxorg__s3__program_learner_report",
        "stg__mitxonline__openedx__courseware_studentmodulehistoryextended",
        "stg__mitxpro__openedx__courseware_studentmodulehistoryextended",
        "stg__mitxresidential__openedx__courseware_studentmodulehistoryextended",
    ),
    "dimensional": ("tfact_problem_events",),
}

# dbt statuses that leave a node unbuilt or a test unmet.
FAILED_STATUSES = frozenset({"error", "fail", "runtime error"})


def parallel_schema(layer: str) -> str:
    """Return the parallel run's Glue database for *layer*."""
    return f"{PARALLEL_SCHEMA}_{layer}"


def parallel_build_vars(allow_deletes: Sequence[str] = ()) -> list[str]:
    """Return the ``--vars`` for a parallel-build invocation.

    ``schema_suffix`` is what the raw sources strip from the profile schema to
    find ol_warehouse_production_raw. ``dagster_source_schema`` points the
    sources Dagster assets write (courseware and feedback intermediate tables,
    the risk scores in reporting) at the canonical schemas, the only ones
    Dagster writes.

    :param allow_deletes: snapshots whose ``raw_history_delete_guard`` this run
        lets through, already resolved by ``allowed_delete_snapshots``.
    """
    project_vars: dict[str, Any] = {
        "schema_suffix": PARALLEL_SCHEMA_SUFFIX,
        "dagster_source_schema": CANONICAL_SCHEMA,
    }
    if allow_deletes:
        project_vars["raw_history_allow_deletes"] = list(allow_deletes)
    return ["--vars", json.dumps(project_vars)]


def create_profile_schema_sql(location_roots: Mapping[str, str]) -> str:
    """Return the DDL that creates the profile schema with a location if it is missing.

    Seeds build into the profile schema itself, and dbt-starrocks creates it with
    a bare CREATE DATABASE when it cannot connect to it, which in Glue has no
    location. Same location rule as the project's starrocks__create_schema:
    ``<root>/<schema>``.

    :param location_roots: the project's ``iceberg_schema_location_roots`` var.
    """
    location = f"{location_roots[PARALLEL_CATALOG]}/{PARALLEL_SCHEMA}"
    return (
        f"CREATE DATABASE IF NOT EXISTS `{PARALLEL_CATALOG}`.`{PARALLEL_SCHEMA}` "
        f'PROPERTIES ("location" = "{location}")'
    )


def missing_seeded_tables(list_tables: Callable[[str], set[str]]) -> list[str]:
    """Return the seeded models' tables absent from the parallel schemas.

    :param list_tables: returns the table names in a Glue database of the
        parallel catalog, empty when the database does not exist.
    :returns: ``<database>.<table>`` for each missing one, in declaration order.
    :rtype: list[str]
    """
    missing: list[str] = []
    for layer, models in SEEDED_MODELS.items():
        database = parallel_schema(layer)
        present = list_tables(database)
        missing.extend(f"{database}.{m}" for m in models if m not in present)
    return missing


def summarize_run_results(
    run_results: Mapping[str, Any],
) -> tuple[Counter[str], list[str]]:
    """Count a dbt run_results.json by status and list the nodes that failed.

    :returns: the status counts, and ``<unique_id>: <message>`` for each node
        whose status is in FAILED_STATUSES.
    :rtype: tuple[Counter[str], list[str]]
    """
    counts: Counter[str] = Counter()
    failed: list[str] = []
    for result in run_results["results"]:
        status = result["status"]
        counts[status] += 1
        if status in FAILED_STATUSES:
            message = (result.get("message") or "").splitlines()
            failed.append(f"{result['unique_id']}: {message[0] if message else ''}")
    return counts, failed
