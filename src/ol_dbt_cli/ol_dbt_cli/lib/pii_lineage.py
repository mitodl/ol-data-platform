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
numeric aggregate, a hash (a surrogate key), a length, or an ordering,
partition or ``max_by`` key. Casts, string cleanup, ``coalesce``,
``min``/``max``, ``array_agg``, ``max_by``'s value, ``case ... then email``
and the like keep the value, so ``lower(email)`` is as sensitive as
``email``. So does a ``case`` that relabels it, i.e. compares it only to
literals and returns only string literals (``case when gender = 'm' then
'Male'``).

Declaring ``PII.None`` on a model column says it holds no personal data
whatever lineage gives it, e.g. a value derived in a way the rules above miss.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from enum import StrEnum
from graphlib import TopologicalSorter
from typing import Any

from sqlglot import exp, parse_one
from sqlglot.lineage import Node, lineage

# StarRocks' join hint, e.g. `join [broadcast] t`. sqlglot's StarRocks dialect rejects
# it, and it has no effect on which columns a value flows through.
_STARROCKS_JOIN_HINT = re.compile(r"\b(join)[ \t]*\[(?:broadcast|shuffle|bucket|colocate)\]", re.IGNORECASE)


class PiiTag(StrEnum):
    SENSITIVE = "PII.Sensitive"
    NON_SENSITIVE = "PII.NonSensitive"
    NONE = "PII.None"


class Origin(StrEnum):
    """Why a column carries its tag. The sync writes each as a different OpenMetadata label type."""

    DECLARED = "declared"
    GLOSSARY = "glossary"
    PROPAGATED = "propagated"


# PII.None is only declared, to say a column lineage would tag holds no
# personal data; it never propagates.
SEVERITY = {PiiTag.NONE: 0, PiiTag.NON_SENSITIVE: 1, PiiTag.SENSITIVE: 2}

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
    """Two tags for one column, for review: the one kept and the one it overrides.

    Either a declared or glossary tag that differs from what lineage would
    propagate, or (on a source that reads a model back) the model's tag and a
    different tag the source declares.
    """

    unique_id: str
    column: str
    kept: ColumnTag
    overridden: ColumnTag


@dataclass
class Resolution:
    tags: dict[str, dict[str, ColumnTag]]
    """unique_id -> column name (lowercase) -> its tag. Only tagged columns appear."""
    conflicts: list[Conflict]
    failures: dict[str, str]
    """unique_id -> why its SQL could not be read, for models with a tagged upstream."""
    incomplete: set[str]
    """The failed models and everything downstream of them, whose propagated tags may be missing some."""
    aliases: dict[str, str] = field(default_factory=dict)
    """Source unique_id -> the node in the same manifest it was read as (a model read back through a source)."""


def _relation_key(catalog: str | None, schema: str, name: str) -> str:
    """Key a relation the way compiled SQL names it.

    A dbt-starrocks lake relation has no database and compiles to
    ``schema.table``, so its key has two parts where a Trino one has three.
    """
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


def _is_value_literal(expression: exp.Expr | None) -> bool:
    """Whether *expression* is a string or number literal (``true``/``false`` are not :class:`exp.Literal`)."""
    return isinstance(expression, exp.Literal)


def _decodes(case: exp.Case) -> bool:
    """Whether every branch of *case* returns a string literal, so it maps input values to labels.

    A numeric result (``then 1 else 0``) is a flag, a property of the value.
    """
    ifs = case.args.get("ifs") or []
    return bool(ifs) and all(
        isinstance(result := branch.args.get("true"), exp.Literal) and result.is_string for branch in ifs
    )


def _decoding_branch(child: exp.Expr, parent: exp.Expr) -> exp.If | None:
    """Return the ``when`` branch *child* is decoded by, if *parent* compares it to literals in one.

    ``case when gender = 'm' then 'Male' ... end`` relabels the value rather
    than testing a property of it, so the label carries the value.
    """
    compared = (isinstance(parent, exp.EQ) and _is_value_literal(parent.expression)) or (
        isinstance(parent, exp.In) and bool(parent.expressions) and all(map(_is_value_literal, parent.expressions))
    )
    if not compared or child is not parent.this:
        return None
    condition = parent
    while isinstance(condition.parent, (exp.Or, exp.Paren)):
        condition = condition.parent
    branch = condition.parent
    if not isinstance(branch, exp.If) or condition is not branch.this or not isinstance(branch.parent, exp.Case):
        return None
    return branch if _decodes(branch.parent) else None


def _blocks(node: exp.Expr, child: exp.Expr) -> bool:
    """Whether *node* keeps only a property of its argument *child*."""
    if isinstance(node, _PROPERTY_EXPRESSIONS):
        return True
    if isinstance(node, exp.AggFunc) and not isinstance(node, _VALUE_AGGREGATES):
        return True
    if isinstance(node, (exp.ArgMax, exp.ArgMin)) and child is node.args.get("expression"):
        return True
    if isinstance(node, exp.Order) and child is not node.this:
        return True
    if isinstance(node, exp.If) and child is node.args.get("this"):
        return True
    if isinstance(node, exp.Case) and child is node.args.get("this"):
        return not _decodes(node)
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
            branch = _decoding_branch(child, child.parent)
            if branch is not None:
                child = branch
                continue
            if _blocks(child.parent, child):
                blocked = True
                break
            child = child.parent
        if not blocked:
            return True
    return False


def _strip_alias(expression: exp.Expr) -> exp.Expr:
    return expression.this if isinstance(expression, exp.Alias) else expression


def _column_name(node: Node, dialect: str) -> str:
    """Return the lowercase column name a lineage node reads, unquoted (``u."user id"`` is ``user id``).

    sqlglot names the node for each branch of a ``union`` by the branch's
    index, so for those the name is the branch projection's alias.
    """
    if node.name.rsplit(".", 1)[-1].isdigit():
        return node.expression.alias_or_name.lower()
    return exp.to_column(node.name, dialect=dialect).name.lower()


def _leaf_tags(
    root: Node,
    relations: dict[str, str],
    tags: dict[str, dict[str, ColumnTag]],
    dialect: str,
) -> list[ColumnTag]:
    """Return the tags of every upstream physical column whose value reaches *root*."""
    found: list[ColumnTag] = []
    stack: list[Node] = [root]
    while stack:
        node = stack.pop()
        if not node.downstream and isinstance(node.source, exp.Table):
            table = node.source
            upstream = relations.get(_relation_key(table.catalog, table.db, table.name))
            column = _column_name(node, dialect)
            tag = tags.get(upstream, {}).get(column) if upstream else None
            if tag is not None and tag.tag != PiiTag.NONE:
                found.append(ColumnTag(tag.tag, Origin.PROPAGATED, f"{upstream}.{column}"))
        projection = _strip_alias(node.expression)
        stack.extend(child for child in node.downstream if _value_flows(projection, _column_name(child, dialect)))
    return found


def _schemas(catalog: dict[str, Any], manifest: dict[str, Any]) -> dict[str, dict[str, str]]:
    """Relation key -> column -> type, from the catalog where it has the relation, else the manifest."""
    schemas: dict[str, dict[str, str]] = {}
    for node in (*manifest["nodes"].values(), *manifest["sources"].values()):
        if node.get("schema") and node.get("columns"):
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
        *containers, table = key.split(".")
        level = nested
        for container in containers:
            level = level.setdefault(container, {})
        level[table] = schemas[key]
    return nested


def _propagated(
    node: dict[str, Any],
    relations: dict[str, str],
    schemas: dict[str, dict[str, str]],
    tags: dict[str, dict[str, ColumnTag]],
    nodes: dict[str, dict[str, Any]],
    dialect: str,
) -> dict[str, ColumnTag]:
    """Column -> most severe propagated tag for one model.

    :raises Exception: whatever sqlglot raises on SQL it cannot parse or qualify.
    """
    upstream_keys = [_node_relation_key(nodes[uid]) for uid in node["depends_on"]["nodes"] if uid in nodes]
    compiled = node["compiled_code"]
    if dialect == "starrocks":
        compiled = _STARROCKS_JOIN_HINT.sub(r"\1", compiled)
    sql = parse_one(compiled, dialect=dialect)
    roots = lineage(None, sql, schema=_nested_schema(upstream_keys, schemas), dialect=dialect)
    result: dict[str, ColumnTag] = {}
    for column, root in roots.items():
        found = _leaf_tags(root, relations, tags, dialect)
        if found:
            result[column.lower()] = max(found, key=lambda t: (SEVERITY[t.tag], t.via))
    return result


@dataclass(frozen=True)
class Upstream:
    """What another build resolved for the relations it builds, keyed by relation key.

    The StarRocks build that makes the b2b views reads the dimensional tables
    through sources, but builds them in another invocation (the Trino build),
    so its own manifest cannot resolve them. :func:`upstream` turns that
    build's resolution into one these sources can read.
    """

    tags: dict[str, dict[str, ColumnTag]]
    incomplete: set[str]
    schemas: dict[str, dict[str, str]]
    """Relation key -> column -> type, for qualifying a reader's ``select *``."""


def upstream(manifest: dict[str, Any], catalog: dict[str, Any], resolution: Resolution) -> Upstream:
    """Return the tags *resolution* gives each relation *manifest* builds."""
    tags: dict[str, dict[str, ColumnTag]] = {}
    incomplete: set[str] = set()
    for uid, node in manifest["nodes"].items():
        if not node.get("schema"):
            continue
        key = _node_relation_key(node)
        if uid in resolution.tags:
            tags[key] = resolution.tags[uid]
        if uid in resolution.incomplete:
            incomplete.add(key)
    return Upstream(tags=tags, incomplete=incomplete, schemas=_schemas(catalog, manifest))


def _source_keys(source: dict[str, Any]) -> tuple[str, str]:
    """Return the keys a source's relation can be built under: as named, and without its catalog.

    The source names its catalog, but a dbt-starrocks lake model has no
    database (it builds in the target's catalog).
    """
    name = source.get("identifier") or source["name"]
    return _node_relation_key(source), _relation_key(None, source["schema"], name)


def _read_back_aliases(
    sources: dict[str, dict[str, Any]], built: dict[str, dict[str, Any]], relations: dict[str, str]
) -> dict[str, str]:
    """Return source unique_id -> the node in the same manifest that builds the relation the source names.

    A dimensional model is also declared as a source so that downstream models
    can read it back. Such a source stands for the model: its readers wait for
    the model, inherit its incompleteness, and read its tags.

    :param built: manifest nodes by unique id.
    :param relations: relation key -> unique_id, preferring the node that builds it.
    """
    aliases: dict[str, str] = {}
    for uid, source in sources.items():
        for key in _source_keys(source):
            if (target := relations.get(key)) in built:
                aliases[uid] = target
                break
    return aliases


def _without_cycles(aliases: dict[str, str], sql_nodes: dict[str, dict[str, Any]]) -> dict[str, str]:
    """Drop the aliases whose source is read by a node the aliased model depends on.

    Reading a model back through a source is how a dbt project breaks a cycle
    (e.g. an upstream model reading the previous build of a downstream one).
    Aliasing that source would put the cycle back into the build order.
    """
    parents = {uid: {d for d in n["depends_on"]["nodes"] if d in sql_nodes} for uid, n in sql_nodes.items()}
    kept: dict[str, str] = {}
    for source, target in sorted(aliases.items()):
        readers = {uid for uid, n in sql_nodes.items() if source in n["depends_on"]["nodes"] and uid != target}
        ancestors: set[str] = set()
        pending = list(parents.get(target, ()))
        while pending:
            uid = pending.pop()
            if uid not in ancestors:
                ancestors.add(uid)
                pending.extend(parents.get(uid, ()))
        if not readers & ancestors:
            kept[source] = target
            for reader in readers:
                parents[reader].add(target)
    return kept


def _fill_from_source(
    source: str, kept: dict[str, ColumnTag], declared: dict[str, ColumnTag], conflicts: list[Conflict]
) -> dict[str, ColumnTag]:
    """Return *kept* plus what *source* declares on columns *kept* leaves untagged, reporting where they differ."""
    merged = dict(kept)
    for column, tag in declared.items():
        if merged.setdefault(column, tag).tag != tag.tag:
            conflicts.append(Conflict(source, column, merged[column], tag))
    return merged


def _seed_from_upstream(
    sources: dict[str, dict[str, Any]],
    built_elsewhere: Upstream,
    explicit: dict[str, dict[str, ColumnTag]],
    conflicts: list[Conflict],
) -> tuple[dict[str, dict[str, ColumnTag]], set[str]]:
    """Return the tags of each source whose relation *built_elsewhere* builds, and which of them are incomplete."""
    tags: dict[str, dict[str, ColumnTag]] = {}
    incomplete: set[str] = set()
    for uid, source in sources.items():
        for key in _source_keys(source):
            if key in built_elsewhere.tags or key in built_elsewhere.incomplete:
                built = built_elsewhere.tags.get(key, {})
                if merged := _fill_from_source(uid, built, explicit.get(uid, {}), conflicts):
                    tags[uid] = merged
                if key in built_elsewhere.incomplete:
                    incomplete.add(uid)
                break
    return tags, incomplete


def read_parents(uid: str, node: dict[str, Any], aliases: dict[str, str]) -> list[str]:
    """Return what *node* reads: its parents, with a source aliased to a model read as that model."""
    return [p for d in node["depends_on"]["nodes"] if (p := aliases.get(d, d)) != uid]


def resolve(manifest: dict[str, Any], catalog: dict[str, Any], built_elsewhere: Upstream | None = None) -> Resolution:
    """Resolve the PII tag of every column reachable from a declaration.

    The compiled SQL is read in the dialect of the adapter that compiled it
    (``metadata.adapter_type``). A model whose SQL is missing or cannot be
    read propagates nothing; it and everything downstream of it are reported
    as incomplete.

    A source that reads a model back resolves as the model: the one in this
    manifest that builds its relation, else the one *built_elsewhere* resolved.
    Its declared tags fill columns the model leaves untagged, and one that
    differs from the model's is reported as a conflict, the model's tag kept.

    :param manifest: a dbt manifest with ``compiled_code`` (e.g. production's).
    :param catalog: the matching ``catalog.json``, for the columns ``select *`` expands to.
    :param built_elsewhere: what the build that makes this manifest's upstream relations resolved.
    :raises ValueError: when a column declares more than one PII tag.
    """
    dialect = manifest["metadata"]["adapter_type"]
    nodes: dict[str, dict[str, Any]] = {**manifest["sources"], **manifest["nodes"]}
    relations = {_node_relation_key(n): uid for uid, n in nodes.items() if n.get("schema")}
    schemas = _schemas(catalog, manifest)
    if built_elsewhere is not None:
        schemas = {**built_elsewhere.schemas, **schemas}

    explicit: dict[str, dict[str, ColumnTag]] = {}
    for uid, node in nodes.items():
        for column in (node.get("columns") or {}).values():
            tag = column_declared_tag(column, uid) or column_glossary_tag(column)
            if tag is not None:
                explicit.setdefault(uid, {})[column["name"].lower()] = tag

    sql_nodes = {uid: n for uid, n in manifest["nodes"].items() if n["resource_type"] in _SQL_RESOURCE_TYPES}
    aliases = _read_back_aliases(manifest["sources"], manifest["nodes"], relations)
    aliases = _without_cycles(aliases, sql_nodes)
    # A reader's SQL names the source's relation; read the tags of the node it stands for.
    relations = {key: aliases.get(uid, uid) for key, uid in relations.items()}
    sources_of: dict[str, list[str]] = {}
    for source, target in aliases.items():
        sources_of.setdefault(target, []).append(source)

    graph = {uid: [p for p in read_parents(uid, n, aliases) if p in sql_nodes] for uid, n in sql_nodes.items()}

    conflicts: list[Conflict] = []

    def with_aliased_sources(uid: str, kept: dict[str, ColumnTag]) -> dict[str, ColumnTag]:
        for source in sorted(sources_of.get(uid, [])):
            kept = _fill_from_source(source, kept, explicit.get(source, {}), conflicts)
        return kept

    tags: dict[str, dict[str, ColumnTag]] = {uid: dict(cols) for uid, cols in explicit.items() if uid not in sql_nodes}
    for uid in sources_of:
        if uid not in sql_nodes and (merged := with_aliased_sources(uid, tags.get(uid, {}))):
            tags[uid] = merged
    incomplete_sources: set[str] = set()
    if built_elsewhere is not None:
        unaliased = {uid: s for uid, s in manifest["sources"].items() if uid not in aliases}
        seeded, incomplete_sources = _seed_from_upstream(unaliased, built_elsewhere, explicit, conflicts)
        tags.update(seeded)

    failures: dict[str, str] = {}
    for uid in TopologicalSorter(graph).static_order():
        node = sql_nodes[uid]
        propagated: dict[str, ColumnTag] = {}
        tagged_parent = any(tags.get(parent) for parent in read_parents(uid, node, aliases))
        if tagged_parent and not node.get("compiled_code"):
            # A manifest from `dbt parse` has no compiled SQL; without it lineage
            # can't be read, so this model is unread rather than untagged.
            failures[uid] = "no compiled SQL in the manifest"
        elif tagged_parent:
            try:
                propagated = _propagated(node, relations, schemas, tags, nodes, dialect)
            # sqlglot raises more than SqlglotError (KeyError, ValueError, ...) on
            # SQL it cannot qualify; any of them only means this model is unread.
            except Exception as exc:  # noqa: BLE001
                failures[uid] = f"{type(exc).__name__}: {str(exc).splitlines()[0] if str(exc) else ''}"
        own = explicit.get(uid, {})
        for column, tag in propagated.items():
            kept = own.get(column)
            if kept is not None and kept.tag != tag.tag:
                conflicts.append(Conflict(uid, column, kept, tag))
        merged = with_aliased_sources(uid, {**propagated, **own})
        if merged:
            tags[uid] = merged
    children: dict[str, list[str]] = {}
    for uid, upstream_nodes in graph.items():
        for parent in upstream_nodes:
            children.setdefault(parent, []).append(uid)
    incomplete: set[str] = set(incomplete_sources)
    pending = [*failures, *(u for u, n in sql_nodes.items() if incomplete_sources & set(n["depends_on"]["nodes"]))]
    while pending:
        uid = pending.pop()
        if uid not in incomplete:
            incomplete.add(uid)
            pending.extend(children.get(uid, []))
    return Resolution(tags=tags, conflicts=conflicts, failures=failures, incomplete=incomplete, aliases=aliases)
