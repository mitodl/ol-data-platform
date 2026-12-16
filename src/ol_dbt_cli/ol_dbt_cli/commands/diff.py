"""Diff command — same-engine row/column comparison of two model relations.

Wraps the ``dbt_audit_helper`` package to compare a baseline model against a
candidate model (typically an old vs a migrated mart/reporting model). Because
both relations are built on the *same* engine (default target ``dev_local``, a
local DuckDB reading Iceberg directly), dialect differences cancel and the diff
reflects real data divergence rather than SQL-translation noise.

Design notes (the non-obvious bits):

* Column sets are reconciled BEFORE any comparison runs, so a schema mismatch
  produces a clear structured message instead of a raw SQL error from
  audit_helper. The diff proceeds on the intersection minus ``--exclude-columns``.
* Known non-determinism (e.g. ``dim_user.user_pk`` is an email-keyed surrogate
  that collapses NULL emails) is handled by passing ``--primary-key`` and/or
  ``--exclude-columns``.
* The comparison itself is run via ``dbt show --inline`` invoking audit_helper
  macros with ``--output json``; results are parsed tolerantly from stdout.
* ``--old``/``--new`` normally resolve through ``ref()``, which requires a real
  dbt model in the manifest. ``--old-raw``/``--new-raw`` bypass that, building a
  literal ``api.Relation.create(...)`` instead — for relations dbt doesn't know
  about: an already-materialized table sitting in a different schema/database
  than the current --target.

Driveable both by hand and by CI (Phase 2 auto-diff vs a base ref). See
docs/specs/DBT_WAREHOUSE_CI_QA_SPEC.md §3.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Annotated, Any, Literal

from cyclopts import Parameter
from rich.console import Console
from rich.markup import escape

from ol_dbt_cli.lib.dbt_executable import dbt_executable
from ol_dbt_cli.lib.git_utils import get_repo_root
from ol_dbt_cli.lib.manifest import (
    ManifestRegistry,
    find_manifest,
    load_manifest,
)
from ol_dbt_cli.lib.sql_parser import (
    ParsedModel,
    find_compiled_dir,
    parse_model_file,
    read_macro_sources,
)
from ol_dbt_cli.lib.yaml_registry import SchemaFileError, YamlRegistry, build_yaml_registry

console = Console()
err_console = Console(stderr=True)

# Model and column names are interpolated into inline Jinja SQL passed to
# `dbt show --inline`, so they must be plain dbt identifiers — anything else
# (quotes, braces, whitespace) could inject Jinja/SQL and is rejected up front.
_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# `dbt show --inline` takes the SQL as one argv element, and Linux caps one
# argument at MAX_ARG_STRLEN (128 KiB). The per-column comparison splits its
# columns across queries to stay under half of that.
_MAX_INLINE_SQL_BYTES = 64 * 1024


class InvalidIdentifierError(ValueError):
    """Raised when a user-supplied name is not a safe dbt identifier."""


def _split_columns(values: tuple[str, ...]) -> list[str]:
    """Flatten repeated and comma-separated column arguments into one list.

    Cyclopts consumes exactly one token per flag occurrence, so the repeatable
    form (``-k a -k b``) is the only one it understands natively; ``-k a b`` puts
    ``b`` in the next positional parameter instead. Accepting commas as well means
    ``-k a,b`` and ``-k a -k b`` are equivalent, which is what most people try
    first for a composite key.

    Order is preserved and duplicates are dropped -- a repeated key column would
    otherwise be emitted twice into the surrogate-key expression, and would
    needlessly push a single-column key onto the composite path. Matching is
    case-INSENSITIVE, because unquoted warehouse identifiers are and the rest of
    this path already treats them that way (see ``_validate_identifiers`` and the
    ``pk_lower`` filter in :func:`diff`); the first spelling seen is the one kept,
    since that is what the user wrote and what the emitted SQL should say.

    Empty segments (a trailing comma, ``-k ""``, ``-k ","``) are dropped here
    rather than reaching :func:`_validate_identifiers` as a confusing
    empty-identifier error. Dropping them means an all-empty value flattens to
    ``[]``, which is indistinguishable from the option never being passed -- so
    the caller must reject that case explicitly rather than silently treating it
    as "no key given". See :func:`_require_non_empty`.
    """
    out: list[str] = []
    seen: set[str] = set()
    for value in values:
        for part in value.split(","):
            cleaned = part.strip()
            if cleaned and cleaned.lower() not in seen:
                seen.add(cleaned.lower())
                out.append(cleaned)
    return out


def _require_non_empty(kind: str, flag: str, given: tuple[str, ...], flattened: list[str]) -> None:
    """Reject a column-list option that was supplied but held no usable names.

    ``-k ""`` and ``-k ","`` flatten to nothing. Treating that as "not supplied"
    would silently skip the per-column comparison the user explicitly asked for
    (or silently exclude nothing), where before comma-splitting existed the empty
    string simply failed identifier validation. Silent degradation is worse than a
    loud error for a tool whose output is meant to be trusted, so this fails.
    """
    if given and not flattened:
        msg = f"{flag} was given but contains no column names (values: {', '.join(repr(g) for g in given)})."
        raise InvalidIdentifierError(msg)


def _validate_identifiers(kind: str, names: list[str]) -> None:
    """Reject any *names* that are not plain dbt identifiers.

    Guards against Jinja/SQL injection through the inline template built for
    ``dbt show``. Raises :class:`InvalidIdentifierError` naming the offenders.
    """
    bad = [n for n in names if not _IDENTIFIER_RE.match(n)]
    if bad:
        msg = f"Invalid {kind}: {', '.join(repr(b) for b in bad)}. Expected plain identifiers ([A-Za-z_][A-Za-z0-9_]*)."
        raise InvalidIdentifierError(msg)


class Verdict(StrEnum):
    MATCH = "match"
    MISMATCH = "mismatch"
    SCHEMA_DIVERGENCE = "schema_divergence"


@dataclass
class TypeDifference:
    column: str
    old_type: str
    new_type: str


@dataclass
class ColumnReconciliation:
    only_in_old: list[str] = field(default_factory=list)
    only_in_new: list[str] = field(default_factory=list)
    compared: list[str] = field(default_factory=list)
    # Compared columns whose types differ. Reported, not a divergence: the values
    # are still compared, and a type change alone does not change the verdict.
    type_differences: list[TypeDifference] = field(default_factory=list)

    @property
    def diverged(self) -> bool:
        return bool(self.only_in_old or self.only_in_new)


@dataclass
class ColumnMismatch:
    column: str
    mismatch_rate: float
    mismatched_rows: int
    # Kept out of mismatch_rate: audit_helper charges rows present on only one
    # side against every column, which reports the same missing rows once per
    # column and gives the primary key an impossible nonzero rate.
    missing_in_old: int = 0
    missing_in_new: int = 0


@dataclass
class DiffResult:
    old: str
    new: str
    target: str
    primary_key: list[str]
    excluded_columns: list[str]
    column_reconciliation: ColumnReconciliation
    row_counts: dict[str, int]  # {"old": .., "new": .., "delta": ..}
    column_mismatches: list[ColumnMismatch]
    sample_mismatches: list[dict[str, Any]]
    verdict: Verdict
    # Text-output-only labels annotating each side's source (e.g. "name (raw)")
    # when --old/new-raw make `old`/`new` ambiguous — identical to `old`/`new`
    # for a plain ref()-vs-ref() diff. Kept separate from `old`/`new` so JSON
    # output stays a stable, bare identifier. Uses parens, not brackets —
    # rich.console.print() parses `[...]` as markup and silently swallows
    # anything that isn't a recognized style tag.
    old_label: str
    new_label: str
    notes: list[str] = field(default_factory=list)
    # Rows with no exact full-row match on the other side, from compare_relations
    # -- NOT a count of one-sided rows: a row whose values differ is counted once
    # per side. Reported on its own line since it is not in the per-column rates
    # and sample_mismatches is truncated by --limit.
    unmatched_rows: int = 0


# ---------------------------------------------------------------------------
# Column reconciliation
# ---------------------------------------------------------------------------


def _resolve_columns(
    name: str,
    sql_models_by_name: dict[str, ParsedModel],
    manifest: ManifestRegistry | None,
    yaml_registry: YamlRegistry,
) -> set[str]:
    """Best-effort resolution of a model's output columns.

    Prefers parsed (compiled) SQL output columns, then manifest column metadata,
    then the YAML schema. Column names are lower-cased for a case-insensitive
    comparison (dbt/DuckDB fold unquoted identifiers to lower case).
    """
    parsed = sql_models_by_name.get(name)
    if parsed is not None and parsed.output_columns:
        return {c.lower() for c in parsed.output_columns}
    if manifest is not None:
        model = manifest.get_model(name)
        if model is not None and model.column_names:
            return {c.lower() for c in model.column_names}
    yaml_model = yaml_registry.get_model(name)
    if yaml_model is not None and yaml_model.column_names:
        return {c.lower() for c in yaml_model.column_names}
    return set()


def _resolve_raw_columns(
    name: str,
    dbt_dir: Path,
    target: str,
    *,
    database: str | None = None,
    schema: str | None = None,
) -> tuple[set[str], str | None]:
    """Resolve a raw (non-``ref()``) relation's columns by sampling one row.

    Raw relations (an already-materialized table in another schema) have no
    manifest/YAML metadata to resolve columns from statically, so this samples
    a live row and reads its keys instead.

    Returns ``(columns, error)``. *error* carries the dbt failure message when
    the sampling query itself fails (e.g. the relation doesn't exist) — the
    caller must surface it rather than let an empty column set masquerade as
    "unparsed / not in manifest", which is misleading for a raw relation.
    """
    expr = _relation_jinja(name, raw=True, database=database, schema=schema)
    # Rendered into a Jinja template compiled by dbt (not executed as a raw query
    # here), so the S608 heuristic is a false positive — same as _compare_columns_sql.
    # No literal LIMIT here: `dbt show` already wraps the compiled query in its own
    # limiting logic via --limit below; a second, literal `limit 1` in the SQL text
    # collides with that wrapper and breaks the DuckDB parser.
    inline_sql = f"select * from {{{{ {expr} }}}}"  # noqa: S608
    try:
        rows = _run_dbt_show(inline_sql, dbt_dir, target, limit=1)
    except RuntimeError as exc:
        return set(), str(exc)
    return ({c.lower() for c in rows[0]} if rows else set()), None


def reconcile_columns(
    old_cols: set[str],
    new_cols: set[str],
    exclude_columns: set[str],
) -> ColumnReconciliation:
    """Reconcile two column sets, returning the divergence and the compared set.

    The compared set is the intersection minus excluded columns. Excluded
    columns are dropped from the only_in_* lists too — an intentional exclusion
    is not a divergence.
    """
    exclude = {c.lower() for c in exclude_columns}
    old = {c.lower() for c in old_cols if c.lower() not in exclude}
    new = {c.lower() for c in new_cols if c.lower() not in exclude}
    return ColumnReconciliation(
        only_in_old=sorted(old - new),
        only_in_new=sorted(new - old),
        compared=sorted(old & new),
    )


# One row per column of each side: (side, column_name, data_type). `__OLD__` and
# `__NEW__` are replaced with the two relation expressions; kept out of an
# f-string because every Jinja brace would need doubling.
_COLUMN_TYPES_TEMPLATE = (
    "{%- set ns = namespace(parts=[]) -%}"
    "{%- for side, rel in [('old', __OLD__), ('new', __NEW__)] -%}"
    "{%- for col in adapter.get_columns_in_relation(rel) -%}"
    '{%- do ns.parts.append("select \'" ~ side ~ "\' as side, \'"'
    ' ~ (col.name | replace("\'", "\'\'")) ~ "\' as column_name, \'"'
    ' ~ (col.data_type | replace("\'", "\'\'")) ~ "\' as data_type") -%}'
    "{%- endfor -%}"
    "{%- endfor -%}"
    "{{ ns.parts | join(' union all ') }}"
)


def _column_types_sql(old_expr: str, new_expr: str) -> str:
    return _COLUMN_TYPES_TEMPLATE.replace("__OLD__", old_expr).replace("__NEW__", new_expr)


def _resolve_column_types(
    old: str,
    new: str,
    dbt_dir: Path,
    target: str,
    *,
    old_raw: bool = False,
    new_raw: bool = False,
    old_schema: str | None = None,
    new_schema: str | None = None,
    old_database: str | None = None,
    new_database: str | None = None,
) -> tuple[dict[str, str], dict[str, str]]:
    """Read both relations' column types from the warehouse in one ``dbt show``.

    Returns ``(old_types, new_types)``, each mapping a lower-cased column name to
    its lower-cased data type as the adapter reports it. Raises RuntimeError when
    dbt fails, e.g. because a relation does not exist.
    """
    sql = _column_types_sql(
        _relation_jinja(old, raw=old_raw, database=old_database, schema=old_schema),
        _relation_jinja(new, raw=new_raw, database=new_database, schema=new_schema),
    )
    types: dict[str, dict[str, str]] = {"old": {}, "new": {}}
    for row in _run_dbt_show(sql, dbt_dir, target, limit=_MAX_TYPE_ROWS):
        types[row["side"]][row["column_name"].lower()] = row["data_type"].strip().lower()
    return types["old"], types["new"]


# Rows from the column-types query: two sides of up to this many columns each.
_MAX_TYPE_ROWS = 10_000


_ZONED_TIMESTAMP_RE = re.compile(r"timestamptz|timestamp(\(\d+\))? with time zone")
_PLAIN_TIMESTAMP_RE = re.compile(r"timestamp(\(\d+\))?( without time zone)?")


def _timestamp_kind(data_type: str) -> Literal["zoned", "plain"] | None:
    """Classify a lower-cased type as a zoned timestamp, a plain timestamp, or neither.

    Covers DuckDB (``timestamp with time zone``, ``timestamptz``, ``timestamp``)
    and Trino (``timestamp(6) with time zone``, ``timestamp(6)``) spellings.
    dbt-starrocks reports ``datetime`` for both, so a StarRocks target never
    gets here with a pair to convert.
    """
    if _ZONED_TIMESTAMP_RE.fullmatch(data_type):
        return "zoned"
    if _PLAIN_TIMESTAMP_RE.fullmatch(data_type):
        return "plain"
    return None


def live_compared_columns(
    old_types: dict[str, str], new_types: dict[str, str], exclude_columns: list[str]
) -> list[str]:
    """Return the columns both relations have in the warehouse, minus the excluded ones, in the old side's order."""
    exclude = {c.lower() for c in exclude_columns}
    return [c for c in old_types if c in new_types and c not in exclude]


def column_type_differences(
    old_types: dict[str, str], new_types: dict[str, str], compared: list[str]
) -> list[TypeDifference]:
    """List the compared columns whose types differ between the two sides."""
    return [
        TypeDifference(column=c, old_type=old_types[c], new_type=new_types[c])
        for c in compared
        if c in old_types and c in new_types and old_types[c] != new_types[c]
    ]


def utc_normalized_columns(differences: list[TypeDifference]) -> tuple[frozenset[str], frozenset[str]]:
    """Split the zoned-vs-plain timestamp columns by which side holds the zoned one.

    Returns ``(old_side, new_side)``: the columns to render with
    ``diff_timestamptz_as_utc`` on that side so both sides compare as plain UTC
    timestamps.
    """
    old_side: set[str] = set()
    new_side: set[str] = set()
    for d in differences:
        kinds = (_timestamp_kind(d.old_type), _timestamp_kind(d.new_type))
        if kinds == ("zoned", "plain"):
            old_side.add(d.column)
        elif kinds == ("plain", "zoned"):
            new_side.add(d.column)
    return frozenset(old_side), frozenset(new_side)


def _quote_expr(column: str) -> str:
    """Jinja expression quoting *column*, as compare_relations does, so a reserved word (e.g. ``end``) parses."""
    return f"adapter.quote('{column}')"


def _select_column(column: str, utc_columns: frozenset[str]) -> str:
    """Select *column* quoted, as a plain UTC timestamp when it is in *utc_columns*."""
    name = _quote_expr(column)
    if column in utc_columns:
        return f"{{{{ diff_timestamptz_as_utc({name}) }}}} as {{{{ {name} }}}}"
    return f"{{{{ {name} }}}}"


# ---------------------------------------------------------------------------
# dbt show / audit_helper invocation
# ---------------------------------------------------------------------------


def _extract_show_rows(stdout: str) -> list[dict[str, Any]] | None:
    """Extract the row list from ``dbt show --output json`` stdout.

    For our invocation (``dbt show --inline ... --output json``, default text
    logging) dbt-core emits ``{"show": [ ...rows... ]}`` on stdout — see
    ``dbt.events.types.ShowNode.message``. The non-inline form is
    ``{"node": ..., "show": [...]}`` and a bare list is also accepted. dbt
    interleaves log lines with that document, so we try the whole payload first,
    then scan for an embedded JSON value.

    Returns the row list (possibly empty) when a JSON document is found, or
    ``None`` when no JSON document could be located at all. ``None`` is a *parse
    anomaly* the caller must not treat as "no rows" — otherwise a parsing failure
    would masquerade as a clean, difference-free comparison.
    """

    def _rows_from(obj: Any) -> list[dict[str, Any]] | None:
        if isinstance(obj, dict) and isinstance(obj.get("show"), list):
            return obj["show"]
        if isinstance(obj, list):
            return obj
        return None

    stripped = stdout.strip()
    if stripped:
        try:
            rows = _rows_from(json.loads(stripped))
            if rows is not None:
                return rows
        except json.JSONDecodeError:
            pass

    # Fall back: scan for a JSON document (object OR array) embedded among log
    # lines. raw_decode parses one value from the offset and ignores trailing text.
    decoder = json.JSONDecoder()
    for idx, char in enumerate(stdout):
        if char not in "{[":
            continue
        try:
            obj, _ = decoder.raw_decode(stdout[idx:])
        except json.JSONDecodeError:
            continue
        rows = _rows_from(obj)
        if rows is not None:
            return rows
    return None


def _run_dbt_show(
    inline_sql: str,
    dbt_dir: Path,
    target: str,
    limit: int,
) -> list[dict[str, Any]]:
    """Run ``dbt show --inline`` and return the parsed rows.

    Raises RuntimeError on a dbt failure or a missing dbt binary so the caller
    can surface a clean error and exit non-zero.
    """
    cmd = [
        dbt_executable(),
        "show",
        "--inline",
        inline_sql,
        "--target",
        target,
        "--output",
        "json",
        "--limit",
        str(limit),
    ]
    try:
        result = subprocess.run(  # noqa: S603, S607
            cmd,
            cwd=str(dbt_dir),
            capture_output=True,
            text=True,
            check=True,
        )
    except subprocess.CalledProcessError as exc:
        detail = (exc.stderr or exc.stdout or str(exc)).strip()
        msg = f"dbt show failed: {detail[-500:]}"
        raise RuntimeError(msg) from exc
    except FileNotFoundError as exc:
        msg = f"{dbt_executable()} not found; run `uv sync` from the repo root to install dbt."
        raise RuntimeError(msg) from exc
    except OSError as exc:
        # e.g. E2BIG: the inline SQL is one argv element, which Linux caps at
        # MAX_ARG_STRLEN (128 KiB).
        msg = f"could not run dbt show ({len(inline_sql)} characters of inline SQL): {exc}"
        raise RuntimeError(msg) from exc

    rows = _extract_show_rows(result.stdout)
    if rows is None:
        # dbt exited 0 but we found no JSON document — a parse anomaly (e.g. an
        # unexpected output format from a future dbt version). Fail loudly rather
        # than return [] and let it masquerade as a difference-free comparison.
        head = result.stdout.strip()[:300]
        msg = f"could not parse rows from `dbt show` output (unexpected format). stdout starts: {head!r}"
        raise RuntimeError(msg)
    return rows


def _jinja_list(values: list[str]) -> str:
    """Render a Python list of identifiers as a Jinja list literal."""
    inner = ", ".join(f"'{v}'" for v in values)
    return f"[{inner}]"


# Base alias for the synthetic single-column join key that stands in for a
# composite primary key in the per-column comparison (see `_compare_columns_sql`).
# Deliberately tool-namespaced, but see `_surrogate_alias` -- "unlikely to
# collide" is not the same as "cannot", and the collision failed silently.
_SURROGATE_PK = "ol_dbt_diff_surrogate_key"


def _surrogate_alias(taken: list[str]) -> str:
    """Pick a surrogate-key alias that cannot collide with a real column name.

    If a compared column is itself called ``ol_dbt_diff_surrogate_key``, the
    emitted select would carry that identifier twice -- once for the generated
    key, once for the real column -- and the comparison would use the same name
    as both the join key and the compared column. DuckDB does not reject that:
    it binds to the *first* match, so the comparison compares the generated key
    against itself and reports a perfect match no matter how much the real
    values differ. A silent false negative is the worst outcome for a
    tool whose job is detecting differences, so the alias is derived rather than
    assumed safe.

    Matching is case-insensitive because warehouse identifiers are. The ``_x``
    suffix keeps the result a plain identifier, so it still satisfies
    :data:`_IDENTIFIER_RE`.
    """
    taken_lower = {t.lower() for t in taken}
    alias = _SURROGATE_PK
    while alias.lower() in taken_lower:
        alias += "_x"
    return alias


def _pk_string(values: list[str]) -> str:
    """Render primary key columns as a single quoted, comma-joined SQL fragment.

    audit_helper takes ``primary_key`` as an opaque string it interpolates
    straight into SQL, never as a list -- a Jinja list literal reaches the
    database as the text ``['k1', 'k2']`` and fails to parse. For
    ``compare_relations``/``compare_queries`` the only use is the ``order by``
    of the ``summarize=false`` branch, where a comma-joined column list is
    exactly right.
    """
    return f"'{', '.join(values)}'"


def _relation_jinja(
    name: str,
    *,
    raw: bool = False,
    database: str | None = None,
    schema: str | None = None,
) -> str:
    """Render a relation reference for inline Jinja SQL.

    Normally a plain ``ref('name')`` — requires *name* to be a real dbt model in
    the manifest. When ``raw=True``, builds a literal ``api.Relation.create(...)``
    instead, addressed by *database*/*schema* (defaulting to the current
    ``--target``'s own database/schema) — for relations dbt doesn't know about,
    e.g. an already-materialized table elsewhere.
    """
    if not raw:
        return f"ref('{name}')"
    db = f"'{database}'" if database else "target.database"
    sch = f"'{schema}'" if schema else "target.schema"
    return f"api.Relation.create(database={db}, schema={sch}, identifier='{name}')"


def _compare_relations_sql(
    old: str,
    new: str,
    primary_key: list[str],
    exclude_columns: list[str],
    *,
    summarize: bool,
    old_raw: bool = False,
    new_raw: bool = False,
    old_schema: str | None = None,
    new_schema: str | None = None,
    old_database: str | None = None,
    new_database: str | None = None,
    columns: tuple[str, ...] | list[str] = (),
    old_utc: frozenset[str] = frozenset(),
    new_utc: frozenset[str] = frozenset(),
) -> str:
    """Build inline SQL calling ``audit_helper.compare_relations``.

    With ``summarize=True`` audit_helper returns the ``in_a``/``in_b``/``count``/
    ``percent_of_total`` grouping; with ``summarize=False`` it returns the actual
    differing rows (used to sample mismatches).

    When *old_utc* or *new_utc* names a column, that side's column has to be
    converted before comparing, which compare_relations cannot do. The same
    comparison then goes through ``audit_helper.compare_queries`` with an
    explicit, quoted select list of *columns* on each side: the columns both
    relations have in the warehouse, minus the excluded ones (see
    :func:`live_compared_columns`). compare_relations selects the old
    relation's columns minus the excluded ones, which is the same set whenever
    neither side has a column the other lacks.
    """
    pk_arg = f", primary_key={_pk_string(primary_key)}" if primary_key else ""
    exclude_arg = f", exclude_columns={_jinja_list(exclude_columns)}" if exclude_columns else ""
    a_expr = _relation_jinja(old, raw=old_raw, database=old_database, schema=old_schema)
    b_expr = _relation_jinja(new, raw=new_raw, database=new_database, schema=new_schema)
    summarize_arg = f"summarize={'true' if summarize else 'false'}"
    if old_utc or new_utc:
        a_cols = ", ".join(_select_column(c, old_utc) for c in columns)
        b_cols = ", ".join(_select_column(c, new_utc) for c in columns)
        # Rendered by dbt as a Jinja template, not executed here.
        return (
            f"{{% set a_query %}}select {a_cols} from {{{{ {a_expr} }}}}{{% endset %}}"  # noqa: S608
            f"{{% set b_query %}}select {b_cols} from {{{{ {b_expr} }}}}{{% endset %}}"
            f"{{{{ audit_helper.compare_queries(a_query=a_query, b_query=b_query{pk_arg}, {summarize_arg}) }}}}"
        )
    # `}}` in an f-string is an escape for a single literal `}` (same as `{{` for
    # `{`) — closing the Jinja `{{ ... }}` block from an f-string needs `}}}}`.
    return (
        "{{ audit_helper.compare_relations("
        f"a_relation={a_expr}, b_relation={b_expr}"
        f"{exclude_arg}{pk_arg}, {summarize_arg}) }}}}"
    )


def _column_bucket_aliases(index: int) -> tuple[str, str, str]:
    """Output aliases for column *index*'s three non-matching buckets in :func:`_compare_columns_sql`.

    Positional rather than derived from the column name, so a column name can
    never collide with an alias or another column's, and stays lower case since
    Trino folds unquoted output names to lower case.
    """
    return f"c{index}_mismatched", f"c{index}_missing_in_old", f"c{index}_missing_in_new"


def _compare_columns_sql(
    old: str,
    new: str,
    primary_key: list[str],
    columns: list[str],
    *,
    old_raw: bool = False,
    new_raw: bool = False,
    old_schema: str | None = None,
    new_schema: str | None = None,
    old_database: str | None = None,
    new_database: str | None = None,
    old_utc: frozenset[str] = frozenset(),
    new_utc: frozenset[str] = frozenset(),
) -> str:
    """Build one inline query that buckets every compared column's values at once.

    This replaces one ``audit_helper.compare_column_values`` call per column,
    which cost a ``dbt show`` process and a full outer join per column. Here
    the two sides are joined once on the key and each column's rows are counted
    into buckets with conditional aggregates, so the result is a single row:
    ``total_rows`` plus the three aliases from :func:`_column_bucket_aliases`
    per column, in *columns* order.

    The CASE ladder copies ``default__compare_column_values`` (audit_helper
    0.12) branch for branch, because the order decides which bucket a row
    lands in. Equal values and both-null are a match; then a key missing from
    a (old) or from b (new); anything else (values differ, or null on one side
    only) is a mismatch. So a row missing from one side whose value is null on
    the other side counts as a match, as it did under audit_helper.

    The key has to be one column present on both sides for the equi-join. For a
    composite key a single join column is synthesized on each side with the
    project's ``diff_composite_key`` macro. The macro encodes nulls instead of
    dropping them, so rows whose key components are null still pair up, where
    a plain equi-join drops them.

    ``dbt_utils.generate_surrogate_key`` is deliberately NOT used here: it joins
    components with a literal ``-`` before hashing, without encoding component
    boundaries, so ``('a-b', 'c')`` and ``('a', 'b-c')`` hash identically
    (verified on dbt_utils 1.3.3). That would pair two distinct keys as one row
    and reintroduce the very mispairing a composite key exists to prevent.
    ``diff_composite_key`` length-prefixes each component instead.

    Columns in *old_utc*/*new_utc* are selected on that side as plain UTC
    timestamps (see :func:`utc_normalized_columns`). Key columns among them are
    converted too, scalar or composite, so the join pairs equal instants.
    """
    a_expr = _relation_jinja(old, raw=old_raw, database=old_database, schema=old_schema)
    b_expr = _relation_jinja(new, raw=new_raw, database=new_database, schema=new_schema)
    # Only the key and the compared columns are selected, so the join carries no
    # column that is excluded or exists on one side only.
    if len(primary_key) > 1:
        key = _surrogate_alias([*primary_key, *columns])

        def key_expr(utc: frozenset[str]) -> str:
            # diff_composite_key interpolates each field as SQL text, so a
            # converted component is passed as the macro's rendered expression.
            fields = ", ".join(
                f"diff_timestamptz_as_utc({_quote_expr(k)})" if k in utc else _quote_expr(k) for k in primary_key
            )
            return f"{{{{ diff_composite_key([{fields}]) }}}} as {key}"

        a_select = ", ".join([key_expr(old_utc), *(_select_column(c, old_utc) for c in columns)])
        b_select = ", ".join([key_expr(new_utc), *(_select_column(c, new_utc) for c in columns)])
    else:
        selected = list(dict.fromkeys([primary_key[0], *columns]))
        key = f"{{{{ {_quote_expr(primary_key[0])} }}}}"
        a_select = ", ".join(_select_column(c, old_utc) for c in selected)
        b_select = ", ".join(_select_column(c, new_utc) for c in selected)

    aggregates = ["count(*) as total_rows"]
    for index, column in enumerate(columns):
        quoted = f"{{{{ {_quote_expr(column)} }}}}"
        a_col, b_col = f"a_query.{quoted}", f"b_query.{quoted}"
        matched = f"when {a_col} = {b_col} then null when {a_col} is null and {b_col} is null then null"
        mismatched, missing_in_old, missing_in_new = _column_bucket_aliases(index)
        aggregates.extend(
            [
                f"count(case {matched} when a_query.{key} is null then 1 end) as {missing_in_old}",
                f"count(case {matched} when a_query.{key} is null then null"
                f" when b_query.{key} is null then 1 end) as {missing_in_new}",
                f"count(case {matched} when a_query.{key} is null then null"
                f" when b_query.{key} is null then null else 1 end) as {mismatched}",
            ]
        )
    # Rendered by dbt as a Jinja template, not executed here; the identifiers
    # are validated against _IDENTIFIER_RE or come from the model's own columns.
    return (
        f"with a_query as (select {a_select} from {{{{ {a_expr} }}}}), "  # noqa: S608
        f"b_query as (select {b_select} from {{{{ {b_expr} }}}}) "
        f"select {', '.join(aggregates)} "
        f"from a_query full outer join b_query on a_query.{key} = b_query.{key}"
    )


def _int(value: Any) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def _summarize_relations(rows: list[dict[str, Any]]) -> tuple[dict[str, int], int]:
    """Turn ``compare_relations(summarize=true)`` rows into row counts + mismatch count.

    Each row is grouped by (in_a, in_b) with a ``count``. Rows in A = sum of
    counts where in_a is true; likewise B. Mismatched rows = rows present in only
    one relation.
    """
    old_rows = new_rows = mismatched = 0
    for row in rows:
        in_a = bool(row.get("in_a"))
        in_b = bool(row.get("in_b"))
        count = _int(row.get("count"))
        if in_a:
            old_rows += count
        if in_b:
            new_rows += count
        if in_a != in_b:
            mismatched += count
    counts = {"old": old_rows, "new": new_rows, "delta": new_rows - old_rows}
    return counts, mismatched


# ---------------------------------------------------------------------------
# Output rendering
# ---------------------------------------------------------------------------


def _result_to_dict(result: DiffResult) -> dict[str, Any]:
    return {
        "old": result.old,
        "new": result.new,
        "target": result.target,
        "primary_key": result.primary_key,
        "excluded_columns": result.excluded_columns,
        "column_reconciliation": {
            "only_in_old": result.column_reconciliation.only_in_old,
            "only_in_new": result.column_reconciliation.only_in_new,
            "compared": result.column_reconciliation.compared,
            "type_differences": [
                {"column": d.column, "old_type": d.old_type, "new_type": d.new_type}
                for d in result.column_reconciliation.type_differences
            ],
        },
        "row_counts": result.row_counts,
        "unmatched_rows": result.unmatched_rows,
        "column_mismatches": [
            {
                "column": c.column,
                "mismatch_rate": c.mismatch_rate,
                "mismatched_rows": c.mismatched_rows,
                "missing_in_old": c.missing_in_old,
                "missing_in_new": c.missing_in_new,
            }
            for c in result.column_mismatches
        ],
        "sample_mismatches": result.sample_mismatches,
        "verdict": result.verdict.value,
        "notes": result.notes,
        "old_label": result.old_label,
        "new_label": result.new_label,
    }


def _format_sample_mismatches(
    rows: list[dict[str, Any]], primary_key: list[str], old_label: str, new_label: str
) -> list[str]:
    """Turn raw ``compare_relations(summarize=false)`` rows into readable per-key diffs.

    audit_helper tags each mismatching row with the full row content from
    whichever side(s) it appears on (``in_a``/``in_b``) -- printed as raw JSON,
    the 1-3 fields that actually differ are buried under the ~40 that don't.
    This groups by primary key and reports only the differing fields, or
    "only in <side>" when a row exists on just one side.
    """
    groups: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    for row in rows:
        key = tuple(row.get(k) for k in primary_key)
        groups.setdefault(key, []).append(row)

    pk_desc = ", ".join(primary_key)
    lines: list[str] = []
    for key, group_rows in groups.items():
        key_str = f"{pk_desc}={key[0]}" if len(key) == 1 else f"({pk_desc})={key}"
        a_row = next((r for r in group_rows if r.get("in_a") and not r.get("in_b")), None)
        b_row = next((r for r in group_rows if r.get("in_b") and not r.get("in_a")), None)
        # A non-unique primary key can put more than 2 rows in one group -- flag
        # it rather than silently comparing only the first pair and dropping the
        # rest, which would understate how many rows actually differ.
        extra = f" (+{len(group_rows) - 2} more rows in this key group, not shown)" if len(group_rows) > 2 else ""
        if a_row and not b_row:
            lines.append(f"{key_str}: only in {old_label}{extra}")
        elif b_row and not a_row:
            lines.append(f"{key_str}: only in {new_label}{extra}")
        elif a_row and b_row:
            diffs = [
                f"{field}: {a_row.get(field)!r} → {b_row.get(field)!r}"
                for field in a_row
                if field not in ("in_a", "in_b") and a_row.get(field) != b_row.get(field)
            ]
            lines.append(
                f"{key_str}: " + ("; ".join(diffs) if diffs else "(no field differences in this sample)") + extra
            )
    return lines


def _print_json(result: DiffResult) -> None:
    print(json.dumps(_result_to_dict(result), indent=2))


def _print_text(result: DiffResult) -> None:
    color = {
        Verdict.MATCH: "bold green",
        Verdict.MISMATCH: "bold red",
        Verdict.SCHEMA_DIVERGENCE: "bold yellow",
    }[result.verdict]
    console.print(
        f"\n[{color}]{result.verdict.value.upper()}[/]  "
        f"[bold]{result.old_label}[/] → [bold]{result.new_label}[/]  ([dim]{result.target}[/])"
    )

    recon = result.column_reconciliation
    if recon.diverged:
        if recon.only_in_old:
            console.print(f"   [yellow]Only in {result.old_label}:[/] {', '.join(recon.only_in_old)}")
        if recon.only_in_new:
            console.print(f"   [yellow]Only in {result.new_label}:[/] {', '.join(recon.only_in_new)}")
    console.print(f"   [bold]Compared columns:[/] {len(recon.compared)}")
    if recon.type_differences:
        console.print("   [yellow]Column types differ:[/]")
        for d in recon.type_differences:
            console.print(f"     • {d.column}: {d.old_type} → {d.new_type}")

    rc = result.row_counts
    delta = rc.get("delta", 0)
    delta_str = f"[green]{delta}[/]" if delta == 0 else f"[red]{delta:+d}[/]"
    console.print(
        f"   [bold]Row counts:[/] {result.old_label}={rc.get('old', 0)}  "
        f"{result.new_label}={rc.get('new', 0)}  Δ={delta_str}"
    )
    if result.unmatched_rows:
        console.print(f"   [bold]Rows without an exact match on the other side:[/] [red]{result.unmatched_rows}[/]")

    if result.column_mismatches:
        console.print("   [bold]Column value mismatches[/] (rows present on both sides):")
        for c in result.column_mismatches:
            console.print(f"     • {c.column}: {c.mismatch_rate:.2%} ({c.mismatched_rows} rows)")

    if result.sample_mismatches:
        if result.primary_key:
            formatted = _format_sample_mismatches(
                result.sample_mismatches, result.primary_key, result.old_label, result.new_label
            )
            console.print(f"   [bold]Sample mismatches[/] (first {len(formatted)} keys):")
            for line in formatted:
                console.print(f"     • {line}")
        else:
            # No --primary-key means rows can't be reliably paired across sides,
            # so fall back to the raw full-row dump rather than risk grouping
            # unrelated rows together.
            console.print(f"   [bold]Sample mismatched rows[/] (first {len(result.sample_mismatches)}):")
            for row in result.sample_mismatches:
                console.print(f"     {json.dumps(row, default=str)}")

    for note in result.notes:
        console.print(f"   [dim]{note}[/]")

    console.print(
        f"\n[bold]Summary:[/] {result.verdict.value} — "
        f"row Δ {delta}, {result.unmatched_rows} unmatched row-side(s), "
        f"{len(result.column_mismatches)} column value mismatch(es)."
    )


# ---------------------------------------------------------------------------
# Command
# ---------------------------------------------------------------------------


def diff(
    old: Annotated[
        str,
        Parameter(name=["--old"], help="Baseline model name (the 'before' relation)."),
    ],
    new: Annotated[
        str | None,
        Parameter(
            name=["--new"],
            help="Candidate model name (the 'after' relation). Defaults to --old's value if omitted — "
            "the common case is comparing the same table name via --old-raw against its ref()-resolved build.",
        ),
    ] = None,
    dbt_dir_path: Annotated[
        str | None,
        Parameter(
            name=["--dbt-dir", "-d"],
            help="Path to dbt project root (contains dbt_project.yml). Defaults to src/ol_dbt relative to repo root.",
        ),
    ] = None,
    target: Annotated[
        str,
        Parameter(
            name=["--target", "-t"],
            help=(
                "dbt target to build/compare on (default: dev_local). dev_local uses a local "
                "DuckDB instance reading Iceberg directly and requires no network access; both "
                "sides build on the same engine so dialect differences cancel."
            ),
        ),
    ] = "dev_local",
    primary_key: Annotated[
        tuple[str, ...],
        Parameter(
            name=["--primary-key", "-k"],
            help=(
                "Column(s) uniquely identifying a row, used as the comparison join key. "
                "For a composite key pass a comma-separated list (-k a,b,c) or repeat the flag "
                "(-k a -k b -k c); note that '-k a b c' does NOT work, since only the first "
                "token is consumed. Required for per-column mismatch rates. Use this for models "
                "with known surrogate-key non-determinism (e.g. dim_user.user_pk email-keyed collapse)."
            ),
        ),
    ] = (),
    exclude_columns: Annotated[
        tuple[str, ...],
        Parameter(
            name=["--exclude-columns"],
            help="Column(s) to exclude from the comparison (e.g. non-deterministic load timestamps). "
            "Comma-separated (--exclude-columns a,b) or repeatable, same as --primary-key.",
        ),
    ] = (),
    output_format: Annotated[
        Literal["text", "json"],
        Parameter(name=["--format", "-f"], help="Output format: text (default) or json."),
    ] = "text",
    limit: Annotated[
        int,
        Parameter(name=["--limit"], help="Cap on sample mismatched rows shown (default: 20)."),
    ] = 20,
    auto_build: Annotated[
        bool,
        Parameter(
            name=["--auto-build"],
            help="Run 'dbt build' on both models (on --target) before comparing, so both relations exist. "
            "Skipped for any side marked --old-raw/--new-raw, since raw relations aren't dbt models.",
        ),
    ] = False,
    old_raw: Annotated[
        bool,
        Parameter(
            name=["--old-raw"],
            help="Treat --old as a literal existing relation, not a dbt model — bypasses ref()/manifest "
            "lookup. Use for an already-materialized table dbt doesn't know about (e.g. a snapshot made "
            "with `ol-dbt local snapshot`). Defaults to the current --target's own database/schema; "
            "override with --old-database/--old-schema.",
        ),
    ] = False,
    new_raw: Annotated[
        bool,
        Parameter(name=["--new-raw"], help="Same as --old-raw, but for --new."),
    ] = False,
    old_schema: Annotated[
        str | None,
        Parameter(
            name=["--old-schema"],
            help="Schema override for --old. Requires --old-raw (default: the current --target's schema).",
        ),
    ] = None,
    new_schema: Annotated[
        str | None,
        Parameter(
            name=["--new-schema"],
            help="Schema override for --new. Requires --new-raw (default: the current --target's schema).",
        ),
    ] = None,
    old_database: Annotated[
        str | None,
        Parameter(
            name=["--old-database"],
            help="Database/catalog override for --old. Requires --old-raw (default: the current --target's database).",
        ),
    ] = None,
    new_database: Annotated[
        str | None,
        Parameter(
            name=["--new-database"],
            help="Database/catalog override for --new. Requires --new-raw (default: the current --target's database).",
        ),
    ] = None,
) -> None:
    r"""Diff two dbt model relations (same-engine row/column comparison).

    Reconciles column sets first (so a schema mismatch is reported clearly rather
    than as a raw SQL error), then runs a dbt_audit_helper comparison on the
    intersection minus --exclude-columns. Exits non-zero on any divergence, so it
    is gate-able in CI.

    Examples:
        Compare an old mart against its migrated replacement on local DuckDB:
            ol-dbt diff --old dim_user_old --new dim_user --primary-key user_pk

        Use the model's real grain when no single column is unique. A composite key is
        comma-separated, or the flag repeated -- these two are equivalent, and getting it
        right matters: a single non-unique key pairs rows many-to-many and reports
        mismatches that are an artifact of the join rather than a real difference.
            ol-dbt diff --old m_old --new m_new -k user_email,exam_created_on
            ol-dbt diff --old m_old --new m_new -k user_email -k exam_created_on

        Exclude a non-deterministic column and emit JSON for CI:
            ol-dbt diff --old m_old --new m_new -k id --exclude-columns _loaded_at --format json

        Build both sides first, then compare:
            ol-dbt diff --old m_old --new m_new --auto-build

        Compare two already-materialized copies of the same model across schemas
        (e.g. your personal dev schema vs. real production) on one Trino target:
            ol-dbt diff --target dev_production \\
                --old enrollment_detail_report --old-raw --old-schema ol_warehouse_production_reporting \\
                --new enrollment_detail_report --new-raw --new-schema ol_warehouse_production_<username>_reporting \\
                --primary-key courserunenrollment_id

        Compare a frozen baseline (`ol-dbt local snapshot`) against a rebuild after a
        code change, to isolate the change from any upstream data drift:
            ol-dbt local snapshot enrollment_detail_report --as enrollment_detail_report_baseline
            # ... edit the model, then rebuild it ...
            ol-dbt diff --old enrollment_detail_report_baseline --old-raw \\
                --new enrollment_detail_report --primary-key user_pk

    """
    new = new or old
    primary_key_list = _split_columns(primary_key)
    exclude_list = _split_columns(exclude_columns)
    notes: list[str] = []

    if (old_schema or old_database) and not old_raw:
        err_console.print("[red]Error:[/] --old-schema/--old-database require --old-raw.")
        sys.exit(1)
    if (new_schema or new_database) and not new_raw:
        err_console.print("[red]Error:[/] --new-schema/--new-database require --new-raw.")
        sys.exit(1)

    # Validate every value interpolated into inline Jinja SQL before use.
    try:
        _require_non_empty("primary key", "--primary-key", primary_key, primary_key_list)
        _require_non_empty("excluded column", "--exclude-columns", exclude_columns, exclude_list)
        _validate_identifiers("model name", [old, new])
        _validate_identifiers("primary key", primary_key_list)
        _validate_identifiers("excluded column", exclude_list)
        _validate_identifiers(
            "schema/database override",
            [v for v in (old_schema, new_schema, old_database, new_database) if v],
        )
    except InvalidIdentifierError as exc:
        err_console.print(f"[red]Error:[/] {exc}")
        sys.exit(1)

    if old_raw:
        notes.append(
            f"--old-raw: '{old}' resolved as a literal relation "
            f"(database={old_database or 'target.database'}, schema={old_schema or 'target.schema'})."
        )
    if new_raw:
        notes.append(
            f"--new-raw: '{new}' resolved as a literal relation "
            f"(database={new_database or 'target.database'}, schema={new_schema or 'target.schema'})."
        )

    # Text-output labels disambiguating which side is which when --old/new-raw
    # make the bare `old`/`new` names identical or otherwise ambiguous (e.g.
    # both "enrollment_detail_report"). Unannotated for a plain ref()-vs-ref()
    # diff, where `old`/`new` are already unambiguous.
    old_label = f"{old} (raw)" if old_raw else old
    new_label = f"{new} (raw)" if new_raw else new

    # Resolve dbt project directory (shared preamble with impact/validate).
    if dbt_dir_path:
        dbt_dir = Path(dbt_dir_path).resolve()
    else:
        try:
            dbt_dir = get_repo_root() / "src" / "ol_dbt"
        except RuntimeError:
            dbt_dir = Path("src/ol_dbt").resolve()

    if not (dbt_dir / "dbt_project.yml").exists():
        err_console.print(f"[red]Error:[/] dbt project not found at {dbt_dir}")
        err_console.print("  Use --dbt-dir to specify the path.")
        sys.exit(1)

    # Fail fast with an actionable message rather than letting dbt's raw
    # "N package(s) specified... only M installed" Compilation Error (surfaced
    # through 500 chars of dbt log noise) reach the user.
    if not (dbt_dir / "dbt_packages" / "audit_helper").exists():
        err_console.print(f"[red]Error:[/] the 'audit_helper' dbt package is not installed in {dbt_dir}.")
        err_console.print(f"  Run: cd {dbt_dir} && dbt deps")
        sys.exit(1)

    models_dir = dbt_dir / "models"

    # Build the metadata sources used for column reconciliation.
    compiled_dir = find_compiled_dir(dbt_dir)
    manifest: ManifestRegistry | None = None
    manifest_path = find_manifest(dbt_dir)
    if manifest_path:
        try:
            manifest = load_manifest(manifest_path)
        except Exception as exc:  # noqa: BLE001
            notes.append(f"Could not load manifest ({exc}); reconciling columns from SQL/YAML only.")

    try:
        yaml_registry = build_yaml_registry(models_dir)
    except SchemaFileError as exc:
        err_console.print(f"[red]Error:[/] {escape(str(exc))}")
        sys.exit(1)
    sql_models_by_name: dict[str, ParsedModel] = {}
    macro_sources = read_macro_sources(dbt_dir)
    for sql_file in models_dir.rglob("*.sql"):
        try:
            sql_models_by_name[sql_file.stem] = parse_model_file(
                sql_file, compiled_dir=compiled_dir, macro_sources=macro_sources
            )
        except Exception:  # noqa: BLE001, S112
            continue

    # --- Column reconciliation (before any comparison) ---
    old_raw_error: str | None = None
    new_raw_error: str | None = None
    if old_raw:
        old_cols, old_raw_error = _resolve_raw_columns(old, dbt_dir, target, database=old_database, schema=old_schema)
    else:
        old_cols = _resolve_columns(old, sql_models_by_name, manifest, yaml_registry)
    if new_raw:
        new_cols, new_raw_error = _resolve_raw_columns(new, dbt_dir, target, database=new_database, schema=new_schema)
    else:
        new_cols = _resolve_columns(new, sql_models_by_name, manifest, yaml_registry)

    unresolved_note = "Column set for '{}' could not be resolved (unparsed / not in manifest); reconciliation skipped."
    if not old_cols:
        notes.append(
            f"Column set for '{old}' could not be resolved: {old_raw_error}"
            if old_raw_error
            else unresolved_note.format(old)
        )
    if not new_cols:
        notes.append(
            f"Column set for '{new}' could not be resolved: {new_raw_error}"
            if new_raw_error
            else unresolved_note.format(new)
        )
    recon = reconcile_columns(old_cols, new_cols, set(exclude_list))

    # A mistyped --primary-key is a valid identifier, so identifier validation
    # cannot catch it; without this it reaches the warehouse and comes back as a
    # raw "column not found" SQL error with no hint that the key is at fault.
    # Composite keys multiply the typo surface, so name the offenders here. Only
    # meaningful when the column set actually resolved -- an unresolved set is
    # "unknown", not "empty", and must not be read as "the key does not exist".
    if primary_key_list and old_cols and new_cols:
        known = {c.lower() for c in old_cols} & {c.lower() for c in new_cols}
        unknown = [k for k in primary_key_list if k.lower() not in known]
        if unknown:
            err_console.print(
                f"[red]Error:[/] --primary-key column(s) not present in both relations: "
                f"{', '.join(repr(u) for u in unknown)}."
            )
            err_console.print(f"[dim]Columns common to both: {', '.join(sorted(known))}[/]")
            sys.exit(1)

    # When a column set can't be resolved statically, the schema-divergence gate
    # cannot run — an empty reconciliation is "unverified", NOT "verified equal".
    # Surface this loudly (both output modes) so it is never mistaken for a clean
    # schema check: audit_helper.compare_relations derives its column list from
    # the OLD relation, so a column *added* in the new model would be ignored by
    # the value comparison and is normally caught only by this static gate.
    schema_gate_skipped = not (old_cols and new_cols)
    if schema_gate_skipped:
        notes.append(
            "Schema-divergence gate SKIPPED (columns unresolved) — comparison alone is authoritative "
            "and will not detect columns added in the new model. Run `dbt parse` for full schema validation."
        )
        err_console.print(
            "[yellow]Warning:[/] could not resolve column sets for both models; the schema-divergence "
            "gate was skipped. Columns added in the new model may go undetected — run `dbt parse` "
            "(or point --dbt-dir at a compiled project) for full schema validation."
        )

    # Optionally build both relations first. Raw relations aren't dbt models —
    # they're assumed to already exist (an already-materialized table) — so
    # they're excluded from --select rather than passed to dbt build.
    if auto_build:
        build_targets = [name for name, raw in ((old, old_raw), (new, new_raw)) if not raw]
        if not build_targets:
            notes.append("--auto-build skipped: both --old and --new are raw relations (nothing to build).")
        else:
            # Single space-joined --select value, consistent with ol-dbt run/impact.
            build_cmd = [dbt_executable(), "build", "--target", target, "--select", " ".join(build_targets)]
            if output_format == "text":
                console.print(f"[dim]Running: {' '.join(build_cmd)} ...[/]")
            try:
                subprocess.run(build_cmd, cwd=str(dbt_dir), capture_output=True, text=True, check=True)  # noqa: S603, S607
            except subprocess.CalledProcessError as exc:
                # dbt often logs useful detail to stdout, not stderr — prefer either.
                detail = (exc.stderr or exc.stdout or str(exc)).strip()
                err_console.print(f"[red]Error:[/] dbt build failed: {detail[-500:]}")
                sys.exit(1)
            except FileNotFoundError:
                err_console.print(
                    f"[red]Error:[/] {dbt_executable()} not found; run `uv sync` from the repo root to install dbt."
                )
                sys.exit(1)

    # --- Comparison ---
    row_counts: dict[str, int] = {"old": 0, "new": 0, "delta": 0}
    column_mismatches: list[ColumnMismatch] = []
    sample_mismatches: list[dict[str, Any]] = []
    mismatched_rows = 0

    relation_kwargs: dict[str, Any] = {
        "old_raw": old_raw,
        "new_raw": new_raw,
        "old_schema": old_schema,
        "new_schema": new_schema,
        "old_database": old_database,
        "new_database": new_database,
    }

    # Column names and types, read from the warehouse (so this works even when
    # the static column sets did not resolve). A column only one side has is a
    # divergence, types that differ are reported, and a zoned timestamp facing a
    # plain one is compared as a UTC timestamp.
    old_utc: frozenset[str] = frozenset()
    new_utc: frozenset[str] = frozenset()
    live_columns: list[str] = []
    try:
        old_types, new_types = _resolve_column_types(old, new, dbt_dir, target, **relation_kwargs)
    except RuntimeError as exc:
        notes.append(f"Column types could not be read, so type differences were not checked: {exc}")
    else:
        if old_types and new_types:
            if schema_gate_skipped:
                notes.append(
                    "Column sets were reconciled against the warehouse instead, so a column only one side has "
                    "is still reported as divergence."
                )
            exclude_lower = {c.lower() for c in exclude_list}
            recon.only_in_old = list(
                dict.fromkeys(
                    [*recon.only_in_old, *(c for c in old_types if c not in new_types and c not in exclude_lower)]
                )
            )
            recon.only_in_new = list(
                dict.fromkeys(
                    [*recon.only_in_new, *(c for c in new_types if c not in old_types and c not in exclude_lower)]
                )
            )
            live_columns = live_compared_columns(old_types, new_types, exclude_list)
            try:
                # These names come from the warehouse and are interpolated into
                # the inline Jinja template, so they get the user-input check too.
                _validate_identifiers("warehouse column (use --exclude-columns to skip it)", live_columns)
            except InvalidIdentifierError as exc:
                err_console.print(f"[red]Error:[/] {exc}")
                sys.exit(1)
            recon.type_differences = column_type_differences(old_types, new_types, live_columns)
            # A key column is converted even when --exclude-columns drops it from
            # the value comparison, since it still decides which rows pair.
            converted = [
                c
                for c in live_compared_columns(old_types, new_types, [])
                if c in live_columns or c in {k.lower() for k in primary_key_list}
            ]
            old_utc, new_utc = utc_normalized_columns(column_type_differences(old_types, new_types, converted))
        else:
            notes.append("Column types came back empty for one side, so type differences were not checked.")

    # If the column sets diverge, a value comparison would fail on (or silently
    # skip) the unmatched columns: report the divergence clearly and skip it.
    if recon.diverged:
        notes.append("Column schemas diverge; skipping value comparison. Reconcile columns or use --exclude-columns.")
        _emit_and_exit(
            DiffResult(
                old=old,
                new=new,
                target=target,
                primary_key=primary_key_list,
                excluded_columns=exclude_list,
                column_reconciliation=recon,
                row_counts=row_counts,
                column_mismatches=column_mismatches,
                sample_mismatches=sample_mismatches,
                verdict=Verdict.SCHEMA_DIVERGENCE,
                old_label=old_label,
                new_label=new_label,
                notes=notes,
            ),
            output_format,
        )

    if recon.type_differences:
        notes.append(
            f"{len(recon.type_differences)} compared column(s) have different types on the two sides "
            "(see type_differences); a type change is visible to consumers even where values match."
        )
    if old_utc or new_utc:
        notes.append(
            "Compared as UTC timestamps (timestamp with time zone on one side, without on the other): "
            f"{', '.join(sorted(old_utc | new_utc))}."
        )

    try:
        summary_rows = _run_dbt_show(
            _compare_relations_sql(
                old,
                new,
                primary_key_list,
                exclude_list,
                summarize=True,
                columns=live_columns,
                old_utc=old_utc,
                new_utc=new_utc,
                **relation_kwargs,
            ),
            dbt_dir,
            target,
            limit=1000,
        )
        row_counts, mismatched_rows = _summarize_relations(summary_rows)

        if mismatched_rows:
            sample_mismatches = _run_dbt_show(
                _compare_relations_sql(
                    old,
                    new,
                    primary_key_list,
                    exclude_list,
                    summarize=False,
                    columns=live_columns,
                    old_utc=old_utc,
                    new_utc=new_utc,
                    **relation_kwargs,
                ),
                dbt_dir,
                target,
                limit=limit,
            )

        # Per-column mismatch rates require a primary key. The warehouse's column
        # list is preferred to the static one, which can be stale or partial.
        compared_columns = live_columns or recon.compared
        if primary_key_list and compared_columns:
            # The join key can never hold differing values.
            pk_lower = {k.lower() for k in primary_key_list}
            cols = [c for c in compared_columns if c.lower() not in pk_lower]
            if cols:
                column_mismatches = [
                    mismatch
                    for mismatch in _compare_columns(
                        old,
                        new,
                        primary_key_list,
                        cols,
                        dbt_dir,
                        target,
                        old_utc=old_utc,
                        new_utc=new_utc,
                        **relation_kwargs,
                    )
                    if mismatch.mismatched_rows > 0
                ]
        elif not primary_key_list:
            notes.append("Per-column mismatch rates require --primary-key; skipped.")
    except RuntimeError as exc:
        err_console.print(f"[red]Error:[/] {exc}")
        sys.exit(1)

    # --- Verdict ---
    if row_counts["delta"] != 0 or mismatched_rows > 0 or column_mismatches:
        verdict = Verdict.MISMATCH
    else:
        verdict = Verdict.MATCH

    _emit_and_exit(
        DiffResult(
            old=old,
            new=new,
            target=target,
            primary_key=primary_key_list,
            excluded_columns=exclude_list,
            column_reconciliation=recon,
            row_counts=row_counts,
            column_mismatches=column_mismatches,
            sample_mismatches=sample_mismatches,
            verdict=verdict,
            old_label=old_label,
            new_label=new_label,
            notes=notes,
            unmatched_rows=mismatched_rows,
        ),
        output_format,
    )


def _emit_and_exit(result: DiffResult, output_format: str) -> None:
    """Render the result in the requested format and exit non-zero on divergence."""
    if output_format == "json":
        _print_json(result)
    else:
        _print_text(result)
    if result.verdict != Verdict.MATCH:
        sys.exit(1)


def _compare_columns(
    old: str,
    new: str,
    primary_key: list[str],
    columns: list[str],
    dbt_dir: Path,
    target: str,
    *,
    old_raw: bool = False,
    new_raw: bool = False,
    old_schema: str | None = None,
    new_schema: str | None = None,
    old_database: str | None = None,
    new_database: str | None = None,
    old_utc: frozenset[str] = frozenset(),
    new_utc: frozenset[str] = frozenset(),
) -> list[ColumnMismatch]:
    """Compare every column's values, returning one result per column.

    All columns go into one ``dbt show`` unless the query would pass
    :data:`_MAX_INLINE_SQL_BYTES`, in which case they are split into as few
    queries as fit.

    Only value differences count toward the mismatch rate; rows missing from
    one side are reported apart (see :class:`ColumnMismatch`), and the
    denominator stays the full joined row count. Returns an empty list when the
    join has no rows.
    """

    def build(batch: list[str]) -> str:
        return _compare_columns_sql(
            old,
            new,
            primary_key,
            batch,
            old_raw=old_raw,
            new_raw=new_raw,
            old_schema=old_schema,
            new_schema=new_schema,
            old_database=old_database,
            new_database=new_database,
            old_utc=old_utc,
            new_utc=new_utc,
        )

    results: list[ColumnMismatch] = []
    for batch in _batch_columns(columns, build):
        rows = _run_dbt_show(build(batch), dbt_dir, target, limit=1)
        results.extend(_column_mismatches_from(rows, batch))
    return results


def _batch_columns(columns: list[str], build: Callable[[list[str]], str]) -> list[list[str]]:
    """Split *columns* into as few batches as keep each ``build(batch)`` under :data:`_MAX_INLINE_SQL_BYTES`.

    A single column always forms a batch, however long its SQL.
    """
    batches: list[list[str]] = []
    current: list[str] = []
    for column in columns:
        candidate = [*current, column]
        if current and len(build(candidate).encode()) > _MAX_INLINE_SQL_BYTES:
            batches.append(current)
            current = [column]
        else:
            current = candidate
    if current:
        batches.append(current)
    return batches


def _column_mismatches_from(rows: list[dict[str, Any]], columns: list[str]) -> list[ColumnMismatch]:
    """Read :func:`_compare_columns_sql`'s one result row into a result per column."""
    if len(rows) != 1:
        msg = f"per-column comparison returned {len(rows)} rows; an ungrouped aggregate returns exactly one."
        raise RuntimeError(msg)
    row = {key.lower(): value for key, value in rows[0].items()}
    expected = ["total_rows", *(alias for index in range(len(columns)) for alias in _column_bucket_aliases(index))]
    missing = [alias for alias in expected if alias not in row]
    if missing:
        msg = f"per-column comparison result is missing {', '.join(missing)}."
        raise RuntimeError(msg)
    total = int(row["total_rows"])
    if total == 0:
        return []
    results = []
    for index, column in enumerate(columns):
        mismatched_alias, missing_in_old_alias, missing_in_new_alias = _column_bucket_aliases(index)
        mismatched = int(row[mismatched_alias])
        results.append(
            ColumnMismatch(
                column=column,
                mismatch_rate=mismatched / total,
                mismatched_rows=mismatched,
                missing_in_old=int(row[missing_in_old_alias]),
                missing_in_new=int(row[missing_in_new_alias]),
            )
        )
    return results
