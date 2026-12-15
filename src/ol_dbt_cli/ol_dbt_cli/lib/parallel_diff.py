"""Compare the parallel run's StarRocks-built tables with the Trino-built ones.

Both sides are Iceberg tables in the same Glue catalog, so one StarRocks session
reads both and the engine's own rendering cancels out: a value compares equal
when the two builds stored the same thing. Each model gets, in order of cost:

1. its columns and their types on each side;
2. a row count and an order-independent fingerprint of each side over the
   columns both have;
3. only when the fingerprints differ and the model has a key, a full outer join
   on that key counting, per column, the rows whose values differ.

The session runs with ``time_zone = 'UTC'``: StarRocks reads a Trino-written
``timestamptz`` as a DATETIME in the session's zone, and the StarRocks build
writes zoneless timestamps in UTC.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

CANONICAL_PREFIX = "ol_warehouse_production"
PARALLEL_PREFIX = "ol_warehouse_production_starrocks"

# Columns that differ between any two builds by construction.
DEFAULT_EXCLUDED_COLUMNS = frozenset({"dbt_scd_id", "dbt_updated_at", "dbt_valid_from", "dbt_valid_to", "_dbt_load_id"})

# Separates column values inside a row's fingerprint text, and stands in for
# NULL, so ('a', NULL) and (NULL, 'a') render differently.
_FIELD_SEPARATOR = "\\x1f"
_NULL_MARKER = "\\x00"

_INTEGER_TYPES = ("tinyint", "smallint", "int", "bigint", "largeint", "boolean")
_APPROXIMATE_TYPES = ("float", "double", "decimal")
_UNCOMPARABLE_TYPES = ("array", "map", "struct", "json")

# Decimal places a floating or decimal value is rounded to before comparing, so
# a Trino double and the StarRocks decimal(38,5) it becomes compare equal.
NUMERIC_COMPARISON_SCALE = 5


class NoComparableColumnsError(ValueError):
    """The two sides share no column that can be compared."""


@dataclass(frozen=True)
class ModelSpec:
    """One model to compare: its layer, table name and key, if any.

    The copy compared with the canonical table is the parallel run's unless
    *copy_prefix* names another, e.g. a developer copy
    (``ol_warehouse_production_<name>[_<label>]``).
    """

    unique_id: str
    layer: str
    table: str
    key: tuple[str, ...] = ()
    copy_prefix: str = PARALLEL_PREFIX

    @property
    def canonical(self) -> str:
        return f"{CANONICAL_PREFIX}_{self.layer}.{self.table}"

    @property
    def parallel(self) -> str:
        return f"{self.copy_prefix}_{self.layer}.{self.table}"


@dataclass
class ColumnPlan:
    """Which columns are compared, and which are reported instead."""

    compared: list[str]
    only_canonical: list[str]
    only_parallel: list[str]
    type_differences: dict[str, tuple[str, str]]
    uncomparable: list[str]
    expressions: dict[str, str] = field(default_factory=dict)


def _type_family(data_type: str) -> str:
    lowered = data_type.lower()
    for family in (*_UNCOMPARABLE_TYPES, *_APPROXIMATE_TYPES, *_INTEGER_TYPES):
        if lowered.startswith(family):
            return family
    return lowered.split("(", 1)[0]


def _quote(identifier: str) -> str:
    return "`" + identifier.replace("`", "``") + "`"


def comparison_expression(column: str, canonical_type: str, parallel_type: str) -> str:
    """Return the expression both sides render *column* through before comparing.

    Integers and booleans compare as their text. A floating or decimal value on
    either side is rounded to NUMERIC_COMPARISON_SCALE places as a double, so a
    type change between the builds does not register as a value change.
    Everything else (strings, dates, datetimes) compares as its text.
    """
    families = {_type_family(canonical_type), _type_family(parallel_type)}
    quoted = _quote(column)
    if families & set(_APPROXIMATE_TYPES):
        return f"cast(round(cast({quoted} as double), {NUMERIC_COMPARISON_SCALE}) as varchar)"
    return f"cast({quoted} as varchar)"


def plan_columns(
    canonical: Mapping[str, str],
    parallel: Mapping[str, str],
    excluded: frozenset[str] = DEFAULT_EXCLUDED_COLUMNS,
) -> ColumnPlan:
    """Split the two sides' columns into compared, one-sided and uncomparable ones.

    :param canonical: column name to type on the Trino-built table, in order.
    :param parallel: the same for the StarRocks-built table.
    :raises NoComparableColumnsError: when nothing is left to compare.
    """
    shared = [c for c in canonical if c in parallel and c.lower() not in excluded]
    uncomparable = [
        c for c in shared if {_type_family(canonical[c]), _type_family(parallel[c])} & set(_UNCOMPARABLE_TYPES)
    ]
    compared = [c for c in shared if c not in uncomparable]
    if not compared:
        msg = "the two tables share no comparable column"
        raise NoComparableColumnsError(msg)
    return ColumnPlan(
        compared=compared,
        only_canonical=[c for c in canonical if c not in parallel],
        only_parallel=[c for c in parallel if c not in canonical],
        type_differences={
            c: (canonical[c], parallel[c]) for c in shared if canonical[c].lower() != parallel[c].lower()
        },
        uncomparable=uncomparable,
        expressions={c: comparison_expression(c, canonical[c], parallel[c]) for c in compared},
    )


def _row_text(expressions: Sequence[str]) -> str:
    fields = ", ".join(f"coalesce({e}, '{_NULL_MARKER}')" for e in expressions)
    return f"concat_ws('{_FIELD_SEPARATOR}', {fields})"


def fingerprint_sql(catalog: str, relation: str, plan: ColumnPlan) -> str:
    """Return a query for *relation*'s row count and an order-independent row hash sum.

    The sum of 64-bit row hashes, taken as LARGEINT so it cannot overflow, is
    the same for two tables holding the same multiset of rows.
    """
    text = _row_text([plan.expressions[c] for c in plan.compared])
    return (
        "select count(*) as row_count, "  # noqa: S608
        f"sum(cast(xx_hash3_64({text}) as largeint)) as row_hash_sum "
        f"from {catalog}.{relation}"
    )


def _key_text(key: Sequence[str]) -> str:
    return _row_text([f"cast({_quote(k)} as varchar)" for k in key])


def keyed_comparison_sql(catalog: str, spec: ModelSpec, plan: ColumnPlan) -> str:
    """Return one query counting key coverage and per-column mismatches.

    The result is a single row: ``joined_rows``, ``only_canonical``,
    ``only_parallel``, then ``c<i>`` for each compared column in plan order,
    counting the rows present on both sides whose values differ (NULL on one
    side only counts as different). A key that repeats on a side joins every
    copy with every copy on the other, so those counts include the extra pairs;
    ``duplicate_keys_sql`` is what tells the two apart.
    """
    selected = ", ".join(f"{plan.expressions[c]} as c{i}" for i, c in enumerate(plan.compared))
    side = "select {key} as diff_key, {selected} from {catalog}.{relation}"
    a = side.format(key=_key_text(spec.key), selected=selected, catalog=catalog, relation=spec.canonical)
    b = side.format(key=_key_text(spec.key), selected=selected, catalog=catalog, relation=spec.parallel)
    both = "a.diff_key is not null and b.diff_key is not null"
    counts = [
        "count(*) as joined_rows",
        "sum(case when b.diff_key is null then 1 else 0 end) as only_canonical",
        "sum(case when a.diff_key is null then 1 else 0 end) as only_parallel",
        *(
            f"sum(case when {both} and not (a.c{i} <=> b.c{i}) then 1 else 0 end) as c{i}"
            for i in range(len(plan.compared))
        ),
    ]
    return (
        f"with a as ({a}), b as ({b}) "  # noqa: S608
        f"select {', '.join(counts)} from a full outer join b on a.diff_key = b.diff_key"
    )


def duplicate_keys_sql(catalog: str, relation: str, key: Sequence[str]) -> str:
    """Return a query counting the keys that occur more than once in *relation*."""
    return (
        "select count(*) as duplicate_keys from ("  # noqa: S608
        f"select {_key_text(key)} as k from {catalog}.{relation} "
        "group by 1 having count(*) > 1) d"
    )


def _test_key(node: Mapping[str, Any]) -> tuple[str, ...] | None:
    meta = node.get("test_metadata") or {}
    kwargs = meta.get("kwargs") or {}
    name = meta.get("name")
    if name == "unique" and kwargs.get("column_name"):
        return (kwargs["column_name"],)
    if name == "unique_combination_of_columns":
        return tuple(kwargs.get("combination_of_columns") or ()) or None
    if name == "expect_compound_columns_to_be_unique":
        return tuple(kwargs.get("column_list") or ()) or None
    return None


def model_specs(
    manifest: Mapping[str, Any], layers: Sequence[str] | None = None, copy_prefix: str = PARALLEL_PREFIX
) -> list[ModelSpec]:
    """Return the table and incremental models to compare, with a key for each where one exists.

    The key comes from a uniqueness test attached to the model (the shortest,
    so the join key is the narrowest the tests vouch for), else from its
    ``unique_key`` config. A model with neither is compared by count and
    fingerprint only.
    """
    nodes = manifest["nodes"]
    test_keys: dict[str, list[tuple[str, ...]]] = {}
    for node in nodes.values():
        if node["resource_type"] != "test":
            continue
        test_key = _test_key(node)
        attached = node.get("attached_node")
        if test_key and attached:
            test_keys.setdefault(attached, []).append(test_key)

    specs = []
    for unique_id, node in sorted(nodes.items()):
        config = node.get("config") or {}
        if node["resource_type"] != "model" or not config.get("enabled", True):
            continue
        if config.get("materialized") not in {"table", "incremental"}:
            continue
        layer = config.get("schema")
        if not layer or (layers and layer not in layers):
            continue
        candidates = test_keys.get(unique_id, [])
        unique_key = config.get("unique_key")
        key: tuple[str, ...] = ()
        if candidates:
            key = min(candidates, key=len)
        elif isinstance(unique_key, str):
            key = (unique_key,)
        elif unique_key:
            key = tuple(unique_key)
        specs.append(ModelSpec(unique_id, layer, node.get("alias") or node["name"], key, copy_prefix))
    return specs


def describe_sql(catalog: str, relation: str) -> str:
    """Return the statement listing *relation*'s columns and types."""
    return f"describe {catalog}.{relation}"


def _columns(rows: Sequence[Mapping[str, Any]]) -> dict[str, str]:
    return {row["Field"]: row["Type"] for row in rows}


def compare_model(
    spec: ModelSpec,
    query: Callable[[str], list[dict[str, Any]]],
    catalog: str,
    excluded: frozenset[str] = DEFAULT_EXCLUDED_COLUMNS,
) -> dict[str, Any]:
    """Compare one model's two tables and return the result as a JSON-able dict.

    ``status`` is one of ``match`` (same row count and fingerprint), ``differs``
    (with per-column mismatch counts when the model has a key),
    ``missing_canonical``/``missing_parallel`` (a side's table does not
    exist) or ``no_comparable_columns``. A query error propagates; the caller
    records it.

    :param query: runs one statement and returns its rows as dicts.
    """
    result: dict[str, Any] = {
        "unique_id": spec.unique_id,
        "layer": spec.layer,
        "table": spec.table,
        "key": list(spec.key),
    }
    sides = {}
    for side, relation in (("canonical", spec.canonical), ("parallel", spec.parallel)):
        try:
            sides[side] = _columns(query(describe_sql(catalog, relation)))
        except LookupError:
            result["status"] = f"missing_{side}"
            return result
    try:
        plan = plan_columns(sides["canonical"], sides["parallel"], excluded)
    except NoComparableColumnsError:
        result["status"] = "no_comparable_columns"
        return result
    result |= {
        "only_canonical": plan.only_canonical,
        "only_parallel": plan.only_parallel,
        "type_differences": {c: list(t) for c, t in plan.type_differences.items()},
        "uncomparable": plan.uncomparable,
    }
    canonical = query(fingerprint_sql(catalog, spec.canonical, plan))[0]
    parallel = query(fingerprint_sql(catalog, spec.parallel, plan))[0]
    result["rows"] = {"canonical": int(canonical["row_count"]), "parallel": int(parallel["row_count"])}
    if canonical == parallel:
        result["status"] = "match"
        return result
    result["status"] = "differs"
    if not spec.key or any(k not in sides["canonical"] or k not in sides["parallel"] for k in spec.key):
        result["unkeyed_reason"] = "no key" if not spec.key else "key column missing on a side"
        return result
    result["duplicate_keys"] = {
        side: int(query(duplicate_keys_sql(catalog, relation, spec.key))[0]["duplicate_keys"])
        for side, relation in (("canonical", spec.canonical), ("parallel", spec.parallel))
    }
    keyed = query(keyed_comparison_sql(catalog, spec, plan))[0]
    result["keyed"] = {
        "joined_rows": int(keyed["joined_rows"]),
        "only_canonical": int(keyed["only_canonical"] or 0),
        "only_parallel": int(keyed["only_parallel"] or 0),
        "mismatched_columns": {
            column: int(keyed[f"c{i}"] or 0) for i, column in enumerate(plan.compared) if int(keyed[f"c{i}"] or 0)
        },
    }
    return result


def _row_counts(result: Mapping[str, Any]) -> str:
    rows = result.get("rows")
    if not rows:
        return ""
    return f"{rows['canonical']:,} / {rows['parallel']:,}"


def _detail(result: Mapping[str, Any]) -> str:
    parts = []
    if keyed := result.get("keyed"):
        if keyed["only_canonical"] or keyed["only_parallel"]:
            parts.append(
                f"keys only in Trino {keyed['only_canonical']:,}, only in StarRocks {keyed['only_parallel']:,}"
            )
        mismatched = sorted(keyed["mismatched_columns"].items(), key=lambda kv: -kv[1])
        if mismatched:
            parts.append("columns: " + ", ".join(f"{c} {n:,}" for c, n in mismatched[:8]))
    if dupes := result.get("duplicate_keys"):
        if any(dupes.values()):
            parts.append(f"duplicate keys {dupes['canonical']:,} / {dupes['parallel']:,}")
    for label, field_name in (("only in Trino", "only_canonical"), ("only in StarRocks", "only_parallel")):
        if result.get(field_name):
            parts.append(f"{label}: {', '.join(result[field_name])}")
    if result.get("type_differences"):
        parts.append(f"{len(result['type_differences'])} type differences")
    if result.get("error"):
        parts.append(result["error"].splitlines()[0][:200])
    return "; ".join(parts)


def render_report(results: Sequence[Mapping[str, Any]]) -> str:
    """Render the per-model results as a markdown report grouped by layer."""
    lines = ["# Parallel run: StarRocks build vs Trino build", ""]
    by_layer: dict[str, list[Mapping[str, Any]]] = {}
    for result in results:
        by_layer.setdefault(result["layer"], []).append(result)
    lines.append("| Layer | Models | Match | Differ | Missing | Error |")
    lines.append("| --- | --- | --- | --- | --- | --- |")
    for layer, layer_results in sorted(by_layer.items()):
        statuses = [r["status"] for r in layer_results]
        lines.append(
            f"| {layer} | {len(statuses)} | {statuses.count('match')} | {statuses.count('differs')} | "
            f"{sum(s.startswith('missing') for s in statuses)} | {statuses.count('error')} |"
        )
    for layer, layer_results in sorted(by_layer.items()):
        lines += [
            "",
            f"## {layer}",
            "",
            "| Model | Status | Rows (Trino / StarRocks) | Detail |",
            "| --- | --- | --- | --- |",
        ]
        for r in sorted(layer_results, key=lambda r: (r["status"] == "match", r["table"])):
            lines.append(f"| {r['table']} | {r['status']} | {_row_counts(r)} | {_detail(r)} |")
    return "\n".join(lines) + "\n"
