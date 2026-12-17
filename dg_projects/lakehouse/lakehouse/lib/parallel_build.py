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

# Run tag naming the delete+insert models a build may have left half-replaced.
# Their DELETE and INSERT are two Iceberg commits
# (macros/starrocks_incremental_delete_insert.sql), so one that fails after its
# DELETE leaves keys deleted, and the next run doesn't always select them again
# (tfact_problem_events' watermark is its newest stored event). "unknown" while
# dbt runs, so a run killed mid-build keeps it.
PARTIAL_DELETE_TAG = "parallel_build/partial_delete_models"
PARTIAL_DELETE_UNKNOWN = "unknown"
PARTIAL_DELETE_NONE = "none"

# Run tag holding the id of the run that wrote PARTIAL_DELETE_TAG. Run monitoring
# resumes a run whose pod died under the same id, so a run that finds its own id
# here is a second attempt. Re-executing a run from the UI copies both tags, and the
# id shows that they are its parent's.
TAGGED_BY_RUN_TAG = "parallel_build/tagged_by_run"

# Keeps the run pod on on-demand nodes. The run pods' karpenter.sh/do-not-disrupt
# doesn't stop a spot reclaim, which took the 2026-12-17 run's pod two hours in.
# The managed core nodes don't carry this label, so it keeps the pod off those too:
# a node group rollout drains them whatever the annotation says.
ON_DEMAND_RUN_TAGS: Mapping[str, Any] = {
    "dagster-k8s/config": {
        "pod_spec_config": {
            "node_selector": {"karpenter.sh/capacity-type": "on-demand"}
        }
    }
}

# What StarRocks reports when a CN leaves under a running query, as opposed to a
# fault in the model. On 2026-12-16 Karpenter replaced drifted CN nodes during
# the build, and two queries failed with the first two: "Host is down" is
# brpc's E112, whose text ("Not connected to <ip>:8060 yet") is too loose to
# match on. The last is QA's 2026-11-23 build, whose autoscaler removed every
# CN mid-build.
NODE_LOSS_ERRORS = (
    "Backend node not found",
    "Host is down",
    "No alive backend or compute node",
)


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


def partial_delete_models(
    run_results: Mapping[str, Any], manifest_nodes: Mapping[str, Mapping[str, Any]]
) -> list[str]:
    """Return the delete+insert models that failed in a build, by name.

    :param run_results: the build's run_results.json.
    :param manifest_nodes: the ``nodes`` of the build's manifest.json.
    :returns: their names, sorted.
    :rtype: list[str]
    """
    return sorted(
        manifest_nodes[result["unique_id"]]["name"]
        for result in run_results["results"]
        if result["status"] in FAILED_STATUSES
        and result["unique_id"] in manifest_nodes
        and manifest_nodes[result["unique_id"]]["config"].get("incremental_strategy")
        == "delete+insert"
    )


def node_loss_retry(
    run_results: Mapping[str, Any], manifest_nodes: Mapping[str, Mapping[str, Any]]
) -> tuple[list[str], list[str]]:
    """Return what to build again after a build lost StarRocks nodes.

    Each node that failed on a NODE_LOSS_ERRORS message is selected with its
    descendants, which the failure left skipped. Everything the first build
    skipped for another failure stays out, so the retry never builds a model
    over a parent that failed and kept its previous run's table: every other
    failed node is excluded with its descendants, and for a failed test the
    models and sources it tests. Each failed delete+insert model is excluded
    with its descendants whatever it failed on: its DELETE may have committed,
    and building it again over the gap can drop those keys for good
    (PARTIAL_DELETE_TAG keeps blocking later builds on it instead).

    :param run_results: the build's run_results.json.
    :param manifest_nodes: the ``nodes`` of the build's manifest.json.
    :returns: the ``--select`` and the ``--exclude`` arguments, the selection
        empty when nothing failed on losing a node.
    :rtype: tuple[list[str], list[str]]
    """
    retryable: set[str] = set()
    blocked = set(partial_delete_models(run_results, manifest_nodes))
    for result in run_results["results"]:
        node = manifest_nodes.get(result["unique_id"])
        if result["status"] not in FAILED_STATUSES or node is None:
            continue
        if any(error in (result.get("message") or "") for error in NODE_LOSS_ERRORS):
            retryable.add(node["name"])
        elif node["resource_type"] == "test":
            blocked.update(
                _selector(parent, manifest_nodes)
                for parent in node["depends_on"]["nodes"]
            )
        else:
            blocked.add(node["name"])
    return (
        [f"{name}+" for name in sorted(retryable - blocked)],
        [f"{name}+" for name in sorted(blocked)],
    )


def _selector(unique_id: str, manifest_nodes: Mapping[str, Mapping[str, Any]]) -> str:
    """Return the dbt selector for a node or a source by its unique_id."""
    if unique_id.startswith("source."):
        _, _, source_name, table = unique_id.split(".", 3)
        return f"source:{source_name}.{table}"
    return manifest_nodes[unique_id]["name"]


def selection_args(select: Sequence[str], exclude: Sequence[str]) -> list[str]:
    """Return ``--select`` and ``--exclude`` for dbt, each with one value.

    dagster-dbt's DbtCliResource.cli reads a single value per flag
    (extract_runtime_selection_from_args) and leaves any further one behind as a
    positional argument, which dbt rejects. dbt splits a value on spaces.
    """
    exclude_args = ["--exclude", " ".join(exclude)] if exclude else []
    return ["--select", " ".join(select), *exclude_args]


def merge_retry_results(
    run_results: Mapping[str, Any], retry_results: Mapping[str, Any]
) -> dict[str, Any]:
    """Return a build's run_results with each node built again taking its retry's.

    :param run_results: the build's run_results.json.
    :param retry_results: the retry's run_results.json.
    :rtype: dict[str, Any]
    """
    retried = {result["unique_id"]: result for result in retry_results["results"]}
    return {
        **run_results,
        "results": [
            retried.get(result["unique_id"], result)
            for result in run_results["results"]
        ],
    }


def partial_delete_tag(models: Sequence[str]) -> str:
    """Return the PARTIAL_DELETE_TAG value for a build whose dbt run finished."""
    return ",".join(models) or PARTIAL_DELETE_NONE


def uncleared_partial_deletes(previous_tag: str | None) -> str | None:
    """Return what the last finished build left uncleared, or None.

    :param previous_tag: PARTIAL_DELETE_TAG of the last finished run that set one,
        None when a later run succeeded or no run has the tag.
    """
    if previous_tag in (None, PARTIAL_DELETE_NONE):
        return None
    return previous_tag


def interrupted_attempt(run_tags: Mapping[str, str], run_id: str) -> str | None:
    """Return what an earlier attempt of this same run left uncleared, or None.

    :param run_tags: the run's tags as the instance has them now.
    :param run_id: the run's id.
    """
    if run_tags.get(TAGGED_BY_RUN_TAG) != run_id:
        return None
    return uncleared_partial_deletes(run_tags.get(PARTIAL_DELETE_TAG))
