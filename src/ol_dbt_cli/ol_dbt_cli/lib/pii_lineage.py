"""Resolve each dbt column's PII classification tag from source declarations and column lineage.

A column's tag comes from, in order of precedence:

1. ``meta.openmetadata.tags`` on the column itself (declared). This is where
   PII is declared on a source, by reading the application's model for what
   the column holds.
2. A glossary identifiability term on the column (``meta.openmetadata.glossary``):
   a direct identifier is ``PII.Sensitive``, an indirect identifier
   ``PII.NonSensitive``. The glossary defines those terms, so a column that
   carries one carries the matching tag and the two cannot disagree.
3. Propagation: the most severe tag among the upstream columns whose values
   flow into the column, read from each model's compiled SQL with sqlglot's
   column lineage.

A value flows into a column unless the path from the upstream column passes
through something that keeps only a property of it: a comparison or boolean
(``email = x``, ``email is null``, ``case when email ...``), a count or other
numeric aggregate, a hash (a surrogate key), a length, or a window's partition
or order key. Casts, string cleanup, ``coalesce``, ``min``/``max``,
``max_by``'s value, ``case ... then email`` and the like keep the value, so
``lower(email)`` is as sensitive as ``email``.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from graphlib import TopologicalSorter
from typing import Any

from sqlglot import exp, parse_one
from sqlglot.errors import SqlglotError
from sqlglot.lineage import Node, lineage


class PiiTag(StrEnum):
    SENSITIVE = "PII.Sensitive"
    NON_SENSITIVE = "PII.NonSensitive"


class Origin(StrEnum):
    """Why a column carries its tag. The sync writes each as a different OpenMetadata label type."""

    DECLARED = "declared"
    GLOSSARY = "glossary"
    PROPAGATED = "propagated"


SEVERITY = {PiiTag.NON_SENSITIVE: 1, PiiTag.SENSITIVE: 2}

GLOSSARY_TAGS = {
    "open-learning.identifiability.direct-identifier": PiiTag.SENSITIVE,
    "open-learning.identifiability.indirect-identifier": PiiTag.NON_SENSITIVE,
}

# Nodes whose compiled SQL is read. Sources and seeds have no SQL; their tags are declared.
_SQL_RESOURCE_TYPES = {"model", "snapshot"}

# Expressions whose result keeps only a property of their inputs, not the value.
_PROPERTY_EXPRESSIONS: tuple[type[exp.Expr], ...] = (
    exp.Predicate,
    exp.Connector,
    exp.Not,
    exp.RowNumber,
    exp.MD5,
    exp.MD5Digest,
    exp.SHA,
    exp.SHA1Digest,
    exp.SHA2,
    exp.SHA2Digest,
    exp.Length,
    exp.Order,
)

# Aggregates that return one of their input values. Every other aggregate
# (count, sum, avg, rank, ...) blocks the value.
_VALUE_AGGREGATES: tuple[type[exp.Expr], ...] = (
    exp.Min,
    exp.Max,
    exp.ArgMax,
    exp.ArgMin,
    exp.AnyValue,
    exp.First,
    exp.Last,
    exp.FirstValue,
    exp.LastValue,
    exp.NthValue,
    exp.Lag,
    exp.Lead,
    exp.ArrayAgg,
    exp.ArrayUniqueAgg,
    exp.GroupConcat,
)


@dataclass(frozen=True)
class ColumnTag:
    tag: PiiTag
    origin: Origin
    via: str
    """What the tag came from: the declaring node, the glossary term, or the upstream ``node.column``."""


@dataclass(frozen=True)
class Conflict:
    """A declared or glossary tag that differs from what lineage would propagate, for review."""

    unique_id: str
    column: str
    kept: ColumnTag
    propagated: ColumnTag


@dataclass
class Resolution:
    tags: dict[str, dict[str, ColumnTag]]
    """unique_id -> column name (lowercase) -> its tag. Only tagged columns appear."""
    conflicts: list[Conflict]
    failures: dict[str, str]
    """unique_id -> why its SQL could not be read, for models with a tagged upstream."""


def _relation_key(catalog: str, schema: str, name: str) -> str:
    return ".".join(part.lower() for part in (catalog, schema, name) if part)


def _node_relation_key(node: dict[str, Any]) -> str:
    name = node.get("identifier") or node.get("alias") or node["name"]
    return _relation_key(node["database"], node["schema"], name)


def column_declared_tag(column: dict[str, Any], unique_id: str) -> ColumnTag | None:
    """Return the PII tag a manifest column declares in ``meta.openmetadata.tags``.

    :raises ValueError: when it declares more than one PII tag.
    """
    tags = {t for t in ((column.get("meta") or {}).get("openmetadata") or {}).get("tags") or [] if t in SEVERITY}
    if len(tags) > 1:
        msg = f"{unique_id} column {column['name']} declares more than one PII tag: {sorted(tags)}"
        raise ValueError(msg)
    return ColumnTag(PiiTag(tags.pop()), Origin.DECLARED, unique_id) if tags else None


def column_glossary_tag(column: dict[str, Any]) -> ColumnTag | None:
    terms = ((column.get("meta") or {}).get("openmetadata") or {}).get("glossary") or []
    implied = [(GLOSSARY_TAGS[t], t) for t in terms if t in GLOSSARY_TAGS]
    if not implied:
        return None
    tag, term = max(implied, key=lambda pair: SEVERITY[pair[0]])
    return ColumnTag(tag, Origin.GLOSSARY, term)


def _blocks(node: exp.Expr, child: exp.Expr) -> bool:
    """Whether *node* keeps only a property of its argument *child*."""
    if isinstance(node, _PROPERTY_EXPRESSIONS):
        return True
    if isinstance(node, exp.AggFunc) and not isinstance(node, _VALUE_AGGREGATES):
        return True
    if isinstance(node, (exp.ArgMax, exp.ArgMin)) and child is node.args.get("expression"):
        return True
    if isinstance(node, exp.If) and child is node.args.get("this"):
        return True
    if isinstance(node, exp.Case) and child is node.args.get("this"):
        return True
    return isinstance(node, exp.Window) and child is not node.this


def _value_flows(projection: exp.Expr, column_name: str) -> bool:
    """Whether some reference to *column_name* in *projection* reaches its result with the value intact.

    A name the projection does not mention (e.g. a ``select *`` passthrough) flows.
    """
    references = [c for c in projection.find_all(exp.Column) if c.name.lower() == column_name]
    if not references:
        return True
    for reference in references:
        child: exp.Expr = reference
        blocked = False
        while child is not projection and child.parent is not None:
            if _blocks(child.parent, child):
                blocked = True
                break
            child = child.parent
        if not blocked:
            return True
    return False


def _strip_alias(expression: exp.Expr) -> exp.Expr:
    return expression.this if isinstance(expression, exp.Alias) else expression


def _referenced_name(child: Node) -> str:
    """Return the column name the parent's projection uses to read *child*.

    sqlglot names the node for each branch of a ``union`` by the branch's
    index, so for those the name is the branch projection's alias.
    """
    name = child.name.rsplit(".", 1)[-1]
    if name.isdigit():
        name = child.expression.alias_or_name
    return name.lower()


def _leaf_tags(
    root: Node,
    relations: dict[str, str],
    tags: dict[str, dict[str, ColumnTag]],
) -> list[ColumnTag]:
    """Return the tags of every upstream physical column whose value reaches *root*."""
    found: list[ColumnTag] = []
    stack: list[Node] = [root]
    while stack:
        node = stack.pop()
        if not node.downstream and isinstance(node.source, exp.Table):
            table = node.source
            upstream = relations.get(_relation_key(table.catalog, table.db, table.name))
            column = node.name.rsplit(".", 1)[-1].lower()
            tag = tags.get(upstream, {}).get(column) if upstream else None
            if tag is not None:
                found.append(ColumnTag(tag.tag, Origin.PROPAGATED, f"{upstream}.{column}"))
        projection = _strip_alias(node.expression)
        stack.extend(child for child in node.downstream if _value_flows(projection, _referenced_name(child)))
    return found


def _schemas(catalog: dict[str, Any], manifest: dict[str, Any]) -> dict[str, dict[str, str]]:
    """Relation key -> column -> type, from the catalog where it has the relation, else the manifest."""
    schemas: dict[str, dict[str, str]] = {}
    for node in (*manifest["nodes"].values(), *manifest["sources"].values()):
        if node.get("database") and node.get("columns"):
            schemas[_node_relation_key(node)] = {
                name.lower(): column.get("data_type") or "varchar" for name, column in node["columns"].items()
            }
    for entry in (*catalog["nodes"].values(), *catalog["sources"].values()):
        md = entry["metadata"]
        schemas[_relation_key(md["database"], md["schema"], md["name"])] = {
            name.lower(): column["type"] for name, column in entry["columns"].items()
        }
    return schemas


def _nested_schema(keys: list[str], schemas: dict[str, dict[str, str]]) -> dict[str, Any]:
    nested: dict[str, Any] = {}
    for key in keys:
        if key not in schemas:
            continue
        catalog_name, schema_name, table = key.split(".")
        nested.setdefault(catalog_name, {}).setdefault(schema_name, {})[table] = schemas[key]
    return nested


def _propagated(
    node: dict[str, Any],
    relations: dict[str, str],
    schemas: dict[str, dict[str, str]],
    tags: dict[str, dict[str, ColumnTag]],
    nodes: dict[str, dict[str, Any]],
) -> dict[str, ColumnTag]:
    """Column -> most severe propagated tag for one model.

    :raises SqlglotError: when its compiled SQL cannot be parsed or qualified.
    """
    upstream_keys = [_node_relation_key(nodes[uid]) for uid in node["depends_on"]["nodes"] if uid in nodes]
    sql = parse_one(node["compiled_code"], dialect="trino")
    roots = lineage(None, sql, schema=_nested_schema(upstream_keys, schemas), dialect="trino")
    result: dict[str, ColumnTag] = {}
    for column, root in roots.items():
        found = _leaf_tags(root, relations, tags)
        if found:
            result[column.lower()] = max(found, key=lambda t: (SEVERITY[t.tag], t.via))
    return result


def resolve(manifest: dict[str, Any], catalog: dict[str, Any]) -> Resolution:
    """Resolve the PII tag of every column reachable from a declaration.

    :param manifest: a dbt manifest with ``compiled_code`` (e.g. production's).
    :param catalog: the matching ``catalog.json``, for the columns ``select *`` expands to.
    :raises ValueError: when a column declares more than one PII tag.
    """
    nodes: dict[str, dict[str, Any]] = {**manifest["sources"], **manifest["nodes"]}
    relations = {_node_relation_key(n): uid for uid, n in nodes.items() if n.get("database")}
    schemas = _schemas(catalog, manifest)

    explicit: dict[str, dict[str, ColumnTag]] = {}
    for uid, node in nodes.items():
        for column in (node.get("columns") or {}).values():
            tag = column_declared_tag(column, uid) or column_glossary_tag(column)
            if tag is not None:
                explicit.setdefault(uid, {})[column["name"].lower()] = tag

    sql_nodes = {
        uid: n
        for uid, n in manifest["nodes"].items()
        if n["resource_type"] in _SQL_RESOURCE_TYPES and n.get("compiled_code")
    }
    graph = {uid: [d for d in n["depends_on"]["nodes"] if d in sql_nodes] for uid, n in sql_nodes.items()}

    tags: dict[str, dict[str, ColumnTag]] = {uid: dict(cols) for uid, cols in explicit.items() if uid not in sql_nodes}
    conflicts: list[Conflict] = []
    failures: dict[str, str] = {}
    for uid in TopologicalSorter(graph).static_order():
        node = sql_nodes[uid]
        propagated: dict[str, ColumnTag] = {}
        if any(tags.get(parent) for parent in node["depends_on"]["nodes"]):
            try:
                propagated = _propagated(node, relations, schemas, tags, nodes)
            except SqlglotError as exc:
                failures[uid] = str(exc).splitlines()[0]
        own = explicit.get(uid, {})
        for column, tag in propagated.items():
            kept = own.get(column)
            if kept is not None and kept.tag != tag.tag:
                conflicts.append(Conflict(uid, column, kept, tag))
        merged = {**propagated, **own}
        if merged:
            tags[uid] = merged
    return Resolution(tags=tags, conflicts=conflicts, failures=failures)
