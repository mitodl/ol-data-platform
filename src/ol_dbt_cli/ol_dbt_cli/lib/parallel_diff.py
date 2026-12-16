"""Compare the parallel run's StarRocks-built tables with the Trino-built ones.

Both sides are Iceberg tables in the same Glue catalog, so one StarRocks session
reads both and the engine's own rendering cancels out: a value compares equal
when the two builds stored the same thing. Each model gets, in order of cost:

1. its columns and their types on each side;
2. a row count and an order-independent fingerprint of each side over the
   columns both have;
3. only when the fingerprints differ, and the model has a key that is unique
   on both sides, a full outer join on that key counting, per column, the rows
   whose values differ.

The session runs with ``time_zone = 'UTC'``: StarRocks reads a Trino-written
``timestamptz`` as a DATETIME in the session's zone, and the StarRocks build
writes zoneless timestamps in UTC.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

CANONICAL_PREFIX = "ol_warehouse_production"
PARALLEL_PREFIX = "ol_warehouse_production_starrocks"

# Columns that differ between any two builds by construction.
DEFAULT_EXCLUDED_COLUMNS = frozenset({"dbt_scd_id", "dbt_updated_at", "dbt_valid_from", "dbt_valid_to", "_dbt_load_id"})

# A row's text is its values, each written as <byte length>:<value> or as
# _NULL_MARKER, joined by _FIELD_SEPARATOR. The length prefix makes the text
# decodable whatever the values hold, so two different rows can't render the
# same, and a NULL (which starts with no digit) can't render as any value.
# Plain text: StarRocks string literals know no \x escapes ('\x1f' is the
# three characters x1f).
_FIELD_SEPARATOR = "|"
_NULL_MARKER = "#NULL#"

_INTEGER_TYPES = ("tinyint", "smallint", "int", "bigint", "largeint", "boolean")
_APPROXIMATE_TYPES = ("float", "double", "decimal")
_NESTED_TYPES = ("array", "map", "struct", "json")
_TEMPORAL_TYPES = ("datetime", "date")

# Decimal places a floating or decimal value is rounded to when the two sides
# store it as different types, so a Trino double and the StarRocks
# decimal(38,5) it becomes compare equal.
NUMERIC_COMPARISON_SCALE = 5

# Models only a StarRocks build has (dbt_project.yml enables them on
# target.type == 'starrocks' and tags them), so Trino has no table to compare.
STARROCKS_ONLY_TAG = "starrocks"

_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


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
    for family in (*_NESTED_TYPES, *_APPROXIMATE_TYPES, *_TEMPORAL_TYPES, *_INTEGER_TYPES):
        if lowered.startswith(family):
            return family
    return lowered.split("(", 1)[0]


def _length_prefixed(expression: str) -> str:
    """Return *expression* as ``<byte length>:<value>``, NULL when it is NULL."""
    return f"concat(cast(length({expression}) as varchar), ':', {expression})"


def _quote(identifier: str) -> str:
    return "`" + identifier.replace("`", "``") + "`"


def _is_scalar_array(data_type: str) -> bool:
    inner = data_type.lower().removeprefix("array<").removesuffix(">")
    return not any(inner.startswith(nested) for nested in _NESTED_TYPES)


def comparison_expression(column: str, canonical_type: str, parallel_type: str) -> str | None:
    """Return the varchar expression both sides render *column* through, or None.

    Scalars compare as their text. When the two sides store a number as
    different types and either is floating or decimal, it is rounded to
    NUMERIC_COMPARISON_SCALE places as a double (``+ 0.0`` turns the -0 a tiny
    negative residual rounds to into 0). A date against a datetime compares as
    the datetime. Maps and structs compare as JSON, arrays of scalars as their
    elements joined. StarRocks casts no array to varchar and no array to JSON,
    so a nested array, or a column whose two sides are of different kinds, is
    not compared (None).
    """
    canonical_family, parallel_family = _type_family(canonical_type), _type_family(parallel_type)
    families = {canonical_family, parallel_family}
    quoted = _quote(column)
    if families & set(_NESTED_TYPES):
        if len(families) > 1:
            return None
        if canonical_family in {"map", "struct"}:
            return f"cast(to_json({quoted}) as varchar)"
        if canonical_family == "json":
            return f"cast({quoted} as varchar)"
        if not (_is_scalar_array(canonical_type) and _is_scalar_array(parallel_type)):
            return None
        elements = f"array_map(e -> {_length_prefixed('e')}, cast({quoted} as array<varchar>))"
        return f"array_join({elements}, '{_FIELD_SEPARATOR}', '{_NULL_MARKER}')"
    same_type = canonical_type.lower() == parallel_type.lower()
    if families & set(_APPROXIMATE_TYPES) and not same_type:
        return f"cast(round(cast({quoted} as double), {NUMERIC_COMPARISON_SCALE}) + 0.0 as varchar)"
    if families == set(_TEMPORAL_TYPES):
        return f"cast(cast({quoted} as datetime) as varchar)"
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
    expressions = {c: comparison_expression(c, canonical[c], parallel[c]) for c in shared}
    compared = {c: e for c, e in expressions.items() if e is not None}
    if not compared:
        msg = "the two tables share no comparable column"
        raise NoComparableColumnsError(msg)
    return ColumnPlan(
        compared=list(compared),
        only_canonical=[c for c in canonical if c not in parallel and c.lower() not in excluded],
        only_parallel=[c for c in parallel if c not in canonical and c.lower() not in excluded],
        type_differences={
            c: (canonical[c], parallel[c]) for c in shared if canonical[c].lower() != parallel[c].lower()
        },
        uncomparable=[c for c in shared if c not in compared],
        expressions=compared,
    )


def _row_text(expressions: Sequence[str]) -> str:
    fields = ", ".join(f"coalesce({_length_prefixed(e)}, '{_NULL_MARKER}')" for e in expressions)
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


def _key_parts(key: Sequence[str], plan: ColumnPlan) -> list[str]:
    return [plan.expressions[k] for k in key]


def _key_is_complete(key: Sequence[str]) -> str:
    return " and ".join(f"{_quote(k)} is not null" for k in key)


def key_profile_sql(catalog: str, relation: str, key: Sequence[str], plan: ColumnPlan) -> str:
    """Return a query counting *relation*'s rows with a NULL key part, and its repeated keys.

    ``duplicate_keys`` counts the rows beyond the first for each complete key
    as the keyed join renders it (two doubles that round to the same value are
    one key there), so 0 means the join pairs each row with at most one.
    """
    complete = _key_is_complete(key)
    columns = ", ".join(_key_parts(key, plan))
    return (
        f"select sum(case when {complete} then 0 else 1 end) as null_keys, "  # noqa: S608
        f"sum(case when {complete} then 1 else 0 end) - count(distinct {columns}) as duplicate_keys "
        f"from {catalog}.{relation}"
    )


def keyed_comparison_sql(catalog: str, spec: ModelSpec, plan: ColumnPlan) -> str:
    """Return one query counting key coverage and per-column mismatches.

    Reads only rows whose key parts are all non-NULL, since the uniqueness
    tests a key comes from don't vouch for NULLs; ``key_profile_sql`` counts
    the rest. The key compares through the same expressions as the values, so
    a key column stored as a different type on each side still joins.

    The result is a single row: ``joined_rows``, ``only_canonical``,
    ``only_parallel``, then ``c<i>`` for each compared column in plan order,
    counting the rows present on both sides whose values differ (NULL on one
    side only counts as different). Run it only for a key unique on both
    sides: a repeated key joins every copy with every copy on the other.
    """
    selected = ", ".join(f"{plan.expressions[c]} as c{i}" for i, c in enumerate(plan.compared))
    key = _row_text(_key_parts(spec.key, plan))
    complete = _key_is_complete(spec.key)
    side = "select {key} as diff_key, {selected} from {catalog}.{relation} where {complete}"
    a = side.format(key=key, selected=selected, catalog=catalog, relation=spec.canonical, complete=complete)
    b = side.format(key=key, selected=selected, catalog=catalog, relation=spec.parallel, complete=complete)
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


def _identifier_key(columns: Sequence[Any] | None) -> tuple[str, ...] | None:
    """Return *columns* as a key, or None when any is an expression rather than a column."""
    if not columns or not all(isinstance(c, str) and _IDENTIFIER.fullmatch(c.strip()) for c in columns):
        return None
    return tuple(c.strip() for c in columns)


def _test_key(node: Mapping[str, Any]) -> tuple[str, ...] | None:
    # A test with a `where` vouches only for a subset (e.g. is_current rows of
    # an SCD2 dimension), so its columns are no key for the whole table.
    if (node.get("config") or {}).get("where"):
        return None
    meta = node.get("test_metadata") or {}
    kwargs = meta.get("kwargs") or {}
    name = meta.get("name")
    if name == "unique":
        return _identifier_key([kwargs.get("column_name")])
    if name == "unique_combination_of_columns":
        return _identifier_key(kwargs.get("combination_of_columns"))
    if name == "expect_compound_columns_to_be_unique":
        return _identifier_key(kwargs.get("column_list"))
    return None


def _config_key(unique_key: Any) -> tuple[str, ...] | None:  # noqa: ANN401
    if isinstance(unique_key, str):
        return _identifier_key([unique_key])
    if isinstance(unique_key, list):
        return _identifier_key(unique_key)
    return None


def model_specs(
    manifest: Mapping[str, Any], layers: Sequence[str] | None = None, copy_prefix: str = PARALLEL_PREFIX
) -> list[ModelSpec]:
    """Return the table and incremental models to compare, with a key for each where one exists.

    The key is the model's ``unique_key`` config (the key its incremental
    merge keeps unique) when that names columns, else the shortest unfiltered
    uniqueness test attached to it. A model with neither is compared by count
    and fingerprint only. Models tagged ``starrocks`` exist only in a
    StarRocks build and are left out.

    :raises ValueError: for a model whose schema or table name is not a plain
        identifier.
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
        if STARROCKS_ONLY_TAG in (node.get("tags") or []):
            continue
        layer = config.get("schema")
        if not layer or (layers and layer not in layers):
            continue
        table = node.get("alias") or node["name"]
        # Both go into SQL as bare identifiers and into result file paths.
        if not all(isinstance(part, str) and _IDENTIFIER.fullmatch(part) for part in (layer, table)):
            msg = f"{unique_id}: schema {layer!r} or table {table!r} is not a plain identifier"
            raise ValueError(msg)
        candidates = test_keys.get(unique_id, [])
        key = _config_key(config.get("unique_key")) or (min(candidates, key=len) if candidates else ())
        specs.append(ModelSpec(unique_id, layer, table, key, copy_prefix))
    return specs


def describe_sql(catalog: str, relation: str) -> str:
    """Return the statement listing *relation*'s columns and types."""
    return f"describe {catalog}.{relation}"


def _columns(rows: Sequence[Mapping[str, Any]]) -> dict[str, str]:
    return {row["Field"]: row["Type"] for row in rows}


def _int(value: Any) -> int:  # noqa: ANN401
    return int(value or 0)


def compare_model(
    spec: ModelSpec,
    query: Callable[[str], list[dict[str, Any]]],
    catalog: str,
    excluded: frozenset[str] = DEFAULT_EXCLUDED_COLUMNS,
) -> dict[str, Any]:
    """Compare one model's two tables and return the result as a JSON-able dict.

    ``status`` is one of:

    - ``match``: same row count and fingerprint, over every column;
    - ``match_shared_columns``: the same, but a column exists on one side
      only or couldn't be compared, so the match covers only the rest;
    - ``differs``: with per-column mismatch counts when the model has a key
      that is unique on both sides, else ``unkeyed_reason``;
    - ``missing_canonical``/``missing_parallel``: a side's table does not exist;
    - ``no_comparable_columns``.

    A query error propagates; the caller records it.

    :param query: runs one statement and returns its rows as dicts. It raises
        LookupError for a DESCRIBE of a table that does not exist.
    """
    result: dict[str, Any] = {
        "unique_id": spec.unique_id,
        "layer": spec.layer,
        "table": spec.table,
        "key": list(spec.key),
        "copy_prefix": spec.copy_prefix,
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
    result["rows"] = {"canonical": _int(canonical["row_count"]), "parallel": _int(parallel["row_count"])}
    if canonical == parallel:
        partial = plan.only_canonical or plan.only_parallel or plan.uncomparable
        result["status"] = "match_shared_columns" if partial else "match"
        return result
    result["status"] = "differs"
    if not spec.key:
        result["unkeyed_reason"] = "no key"
        return result
    if any(k not in plan.expressions for k in spec.key):
        result["unkeyed_reason"] = "a key column is missing or not comparable on a side"
        return result
    profiles = {
        side: query(key_profile_sql(catalog, relation, spec.key, plan))[0]
        for side, relation in (("canonical", spec.canonical), ("parallel", spec.parallel))
    }
    result["null_keys"] = {side: _int(p["null_keys"]) for side, p in profiles.items()}
    result["duplicate_keys"] = {side: _int(p["duplicate_keys"]) for side, p in profiles.items()}
    if any(result["duplicate_keys"].values()):
        result["unkeyed_reason"] = "the key repeats on a side"
        return result
    keyed = query(keyed_comparison_sql(catalog, spec, plan))[0]
    result["keyed"] = {
        "joined_rows": _int(keyed["joined_rows"]),
        "only_canonical": _int(keyed["only_canonical"]),
        "only_parallel": _int(keyed["only_parallel"]),
        "mismatched_columns": {
            column: _int(keyed[f"c{i}"]) for i, column in enumerate(plan.compared) if _int(keyed[f"c{i}"])
        },
    }
    return result


def _row_counts(result: Mapping[str, Any]) -> str:
    rows = result.get("rows")
    if not rows:
        return ""
    return f"{rows['canonical']:,} / {rows['parallel']:,}"


def _detail(result: Mapping[str, Any]) -> str:  # noqa: C901
    parts = []
    if keyed := result.get("keyed"):
        if keyed["only_canonical"] or keyed["only_parallel"]:
            parts.append(
                f"keys only in Trino {keyed['only_canonical']:,}, only in StarRocks {keyed['only_parallel']:,}"
            )
        mismatched = sorted(keyed["mismatched_columns"].items(), key=lambda kv: -kv[1])
        if mismatched:
            parts.append("columns: " + ", ".join(f"{c} {n:,}" for c, n in mismatched[:8]))
    if reason := result.get("unkeyed_reason"):
        parts.append(f"no keyed comparison: {reason}")
    for label in ("duplicate_keys", "null_keys"):
        if (counts := result.get(label)) and any(counts.values()):
            parts.append(f"{label.replace('_', ' ')} {counts['canonical']:,} / {counts['parallel']:,}")
    for label, field_name in (("only in Trino", "only_canonical"), ("only in StarRocks", "only_parallel")):
        if result.get(field_name):
            parts.append(f"{label}: {', '.join(result[field_name])}")
    if result.get("uncomparable"):
        parts.append(f"not compared: {', '.join(result['uncomparable'])}")
    if result.get("type_differences"):
        parts.append(f"{len(result['type_differences'])} type differences")
    if result.get("error"):
        parts.append(result["error"].splitlines()[0][:200])
    return "; ".join(parts).replace("|", "\\|")


_REPORT_NOTE = (
    "Models that read snapshot history (`ol_warehouse_production[_starrocks]_history`) differ "
    "by construction: the parallel build's snapshots start at its first run. "
    "`match_shared_columns` matched on the columns both sides could compare; "
    "the detail lists the rest."
)


def render_report(results: Sequence[Mapping[str, Any]]) -> str:
    """Render the per-model results as a markdown report grouped by layer."""
    lines = ["# Parallel run: StarRocks build vs Trino build", "", _REPORT_NOTE, ""]
    by_layer: dict[str, list[Mapping[str, Any]]] = {}
    for result in results:
        by_layer.setdefault(result["layer"], []).append(result)
    lines.append("| Layer | Models | Match | Match on shared columns | Differ | Missing | Error |")
    lines.append("| --- | --- | --- | --- | --- | --- | --- |")
    for layer, layer_results in sorted(by_layer.items()):
        statuses = [r["status"] for r in layer_results]
        lines.append(
            f"| {layer} | {len(statuses)} | {statuses.count('match')} | {statuses.count('match_shared_columns')} | "
            f"{statuses.count('differs')} | {sum(s.startswith('missing') for s in statuses)} | "
            f"{statuses.count('error')} |"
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
