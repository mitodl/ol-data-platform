"""sqlglot-based SQL column extractor for dbt models.

Handles Jinja templating using Jinja2 rendering with safe fallbacks, allowing
sqlglot to analyse the SQL structure. This is an offline fallback; when
``target/manifest.json`` is available use :mod:`.manifest` instead.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path

import jinja2
import markupsafe
import sqlglot
import sqlglot.expressions as exp
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import Scope, build_scope, traverse_scope

# ---------------------------------------------------------------------------
# Jinja2 rendering (primary path)
# ---------------------------------------------------------------------------


class _SqlSafeUndefined(jinja2.Undefined):
    """Jinja2 Undefined that renders as safe SQL placeholders instead of raising.

    This allows dbt SQL templates that reference undefined variables, macros,
    and adapter-specific functions to render without errors.  The rendered SQL
    will contain placeholder tokens (``__undefined__``, ``__macro__``) that
    sqlglot ignores or treats as opaque identifiers.
    """

    def __str__(self) -> str:
        return "__undefined__"

    def __call__(self, *args: object, **kwargs: object) -> markupsafe.Markup:
        return markupsafe.Markup("__macro__")

    def __getattr__(self, name: str) -> _SqlSafeUndefined:
        if name.startswith("_"):
            raise AttributeError(name)
        return _SqlSafeUndefined(name=name)

    def __iter__(self):  # noqa: ANN201
        return iter([])

    def __len__(self) -> int:
        return 0

    def __bool__(self) -> bool:
        return False


class _UndefinedAdapter(_SqlSafeUndefined):
    """Stand-in for dbt's ``adapter``: undefined, except that ``quote()`` quotes.

    A column named by ``adapter.quote('key')`` (a reserved word on StarRocks) then
    keeps its name in the parsed SQL instead of becoming a placeholder.
    """

    def quote(self, identifier: str) -> str:
        return f'"{identifier}"'


def _make_jinja_env(
    ref_names: list[str],
    source_names: list[str],
    ref_placeholder_map: dict[str, str],
    source_placeholder_map: dict[str, str],
) -> jinja2.Environment:
    """Build a Jinja2 environment with dbt-compatible globals.

    The ``ref()`` and ``source()`` globals collect lineage side-effects into
    the provided lists/maps while returning SQL-safe placeholder identifiers
    that downstream sqlglot parsing can handle.
    """

    def _ref(model_name: str) -> markupsafe.Markup:
        ref_names.append(model_name)
        placeholder = f"ref_{_to_identifier(model_name)}"
        ref_placeholder_map[placeholder] = model_name
        return markupsafe.Markup(placeholder)  # noqa: S704

    def _source(source_name: str, table_name: str) -> markupsafe.Markup:
        source_key = f"{source_name}.{table_name}"
        source_names.append(source_key)
        placeholder = f"source_{_to_identifier(source_name)}_{_to_identifier(table_name)}"
        source_placeholder_map[placeholder] = source_key
        return markupsafe.Markup(placeholder)  # noqa: S704

    def _live_raw_rows(raw_table: str, relation: object = None) -> markupsafe.Markup:
        # The macro selects the raw source less its deleted records. Offline that
        # is the source itself, which lineage and fixture scaffolding need to see.
        if relation is None:
            relation = _source(LIVE_RAW_ROWS_SOURCE_NAME, raw_table)
        return markupsafe.Markup(f"select * from {relation}")  # noqa: S608, S704 — offline placeholder SQL, never executed

    def _config(**_kwargs: object) -> markupsafe.Markup:
        return markupsafe.Markup("")  # noqa: S704

    _no_default: object = object()

    def _var(name: str, default: object = _no_default) -> object:
        return "__var__" if default is _no_default else default

    def _env_var(name: str, default: object = _no_default) -> object:
        return "__env_var__" if default is _no_default else default

    def _is_incremental() -> bool:
        return False

    def _run_query(sql: str) -> list[object]:  # noqa: ARG001
        return []

    env = jinja2.Environment(
        undefined=_SqlSafeUndefined,
        # dbt enables `do`, and a macro file using it (deduplicate_raw_table's)
        # would otherwise fail to load, leaving its macros unexpanded.
        extensions=["jinja2.ext.do"],
        autoescape=False,  # noqa: S701 — generating SQL, not HTML; autoescaping not applicable
        # Allow Jinja2 to handle dbt's {%- -%} whitespace-trimming syntax
        trim_blocks=False,
        lstrip_blocks=False,
    )
    env.globals.update(
        {
            "ref": _ref,
            "source": _source,
            "live_raw_rows": _live_raw_rows,
            "config": _config,
            "var": _var,
            "env_var": _env_var,
            "is_incremental": _is_incremental,
            "run_query": _run_query,
            # Common dbt utils / adapter namespaces — render as safe undefined
            "dbt_utils": _SqlSafeUndefined(name="dbt_utils"),
            "dbt": _SqlSafeUndefined(name="dbt"),
            "adapter": _UndefinedAdapter(name="adapter"),
            "modules": _SqlSafeUndefined(name="modules"),
            "this": _SqlSafeUndefined(name="this"),
            "model": _SqlSafeUndefined(name="model"),
            "execute": False,
            "flags": _SqlSafeUndefined(name="flags"),
            "graph": _SqlSafeUndefined(name="graph"),
            "invocation_id": "__invocation_id__",
            "thread_id": "__thread_id__",
            "target": _SqlSafeUndefined(name="target"),
            "schemas": _SqlSafeUndefined(name="schemas"),
        }
    )
    return env


MacroSources = Mapping[str, str]
"""A dbt project's macro files, as ``{path: file content}``."""


def read_macro_sources(dbt_dir: Path) -> dict[str, str]:
    """Return the macro files under ``<dbt_dir>/macros`` as ``{relative path: content}``."""
    macros_dir = dbt_dir / "macros"
    return {path.relative_to(dbt_dir).as_posix(): path.read_text() for path in sorted(macros_dir.rglob("*.sql"))}


class _DispatchingAdapter(_UndefinedAdapter):
    """Stand-in for dbt's ``adapter`` whose ``dispatch()`` result can be called.

    A dispatching macro calls ``adapter.dispatch(name, package)(*args)``. The
    plain undefined ``adapter`` returns a string from ``dispatch()``, and calling
    a string raises.
    """

    def dispatch(self, *_args: object, **_kwargs: object) -> _SqlSafeUndefined:
        return _SqlSafeUndefined(name="dispatch")


def _return(value: object = "") -> object:
    """Stand in for dbt's ``return()``: emit the value where the macro was called."""
    return value


def _register_project_macros(env: jinja2.Environment, macro_sources: MacroSources) -> None:
    """Make the macros defined in *macro_sources* callable from templates of *env*.

    A file plain Jinja2 cannot load (a ``{% test %}`` or ``{% materialization %}``
    block is dbt syntax) is skipped, and its macros keep rendering as ``__macro__``.
    The project's own ``ref``/``source`` overrides never replace the globals that
    collect lineage.
    """
    reserved = set(env.globals)
    env.globals["adapter"] = _DispatchingAdapter(name="adapter")
    env.globals["return"] = _return
    for source in macro_sources.values():
        try:
            module = env.from_string(source).module
        except Exception:  # noqa: BLE001, S112 — dbt-only syntax, or top-level code needing a dbt context
            continue
        for name, value in vars(module).items():
            if isinstance(value, jinja2.runtime.Macro) and name not in reserved:
                env.globals[name] = _stripped(value)


def _stripped(macro: jinja2.runtime.Macro) -> Callable[..., str]:
    """Return *macro* with the whitespace around its output removed.

    dbt's ``return()`` hands back a dispatching macro's value without the newlines
    of the macro body. Kept, they leave the placeholder on a line of its own, which
    the clean-up in :func:`_render_jinja` reads as a CTE or a broken column.
    """

    def call(*args: object, **kwargs: object) -> str:
        return str(macro(*args, **kwargs)).strip()

    return call


_SQL_COMMENT_RE = re.compile(r"/\*.*?\*/|--[^\n]*", re.DOTALL)
_ONLY_MACRO_CALLS_RE = re.compile(r"__macro__|__undefined__|[\s;]")
# A select list that is one macro call, e.g. `select {{ mitxonline_discount_columns() }} from ...`.
_MACRO_SELECT_LIST_RE = re.compile(r"(?i)\bselect\s*/\* __jinja_macro__ \*/\s*from\b")


def _is_only_macro_calls(rendered: str) -> bool:
    """Return True if *rendered* holds nothing but macro placeholders and SQL comments."""
    return not _ONLY_MACRO_CALLS_RE.sub("", _SQL_COMMENT_RE.sub("", rendered))


def _render_jinja(
    sql: str, macro_sources: MacroSources | None = None
) -> tuple[str, list[str], list[str], dict[str, str], dict[str, str]]:
    """Render a dbt SQL template using Jinja2.

    Returns ``(rendered_sql, ref_names, source_names, ref_placeholder_map, source_placeholder_map)``.
    Raises ``jinja2.TemplateError`` if rendering fails.

    With *macro_sources*, calls to the project's macros expand to the SQL they
    produce instead of the ``__macro__`` placeholder.

    Unlike the regex-based :func:`strip_jinja`, this function properly evaluates
    ``{% if %}`` / ``{% for %}`` control blocks rather than simply stripping them,
    producing SQL that represents *one* valid execution path.
    """
    ref_names: list[str] = []
    source_names: list[str] = []
    ref_placeholder_map: dict[str, str] = {}
    source_placeholder_map: dict[str, str] = {}

    env = _make_jinja_env(ref_names, source_names, ref_placeholder_map, source_placeholder_map)
    if macro_sources is not None:
        _register_project_macros(env, macro_sources)
    template = env.from_string(sql)
    rendered = template.render()

    # A block macro that injects a *CTE definition* renders as "__macro__," alone on
    # its line inside a WITH list (e.g. `{{ deduplicate_raw_table(...) }},` between two
    # named CTEs). The bare standalone-line rule below only matches a placeholder alone
    # on its line, so the trailing comma would leave `__macro__,` as an invalid bare
    # identifier in the CTE list and sqlglot fails with "Could not find outermost
    # SELECT". Replace it with a syntactically valid placeholder CTE first so the
    # surrounding CTE list still parses (the placeholder CTE is never referenced).
    # The leading comma reconnects to the preceding CTE: these injector macros
    # (e.g. deduplicate_raw_table) emit leading-comma CTEs and always follow a
    # `source`/base CTE, which itself carries no trailing comma.
    #
    # The same "placeholder alone on its line, trailing comma" shape also occurs when
    # a macro call is simply the *first argument* of a multi-line function call, e.g.
    # ``coalesce(\n    {{ macro(...) }},\n    regexp_extract(...)\n)``. There the
    # placeholder is not a CTE at all — it is nested inside the call's parens — and
    # rewriting it as a CTE definition corrupts the argument list. sqlglot's
    # error_level=IGNORE then degrades gracefully to a stray ``select 1``, so the
    # model appears to parse cleanly but yields zero output columns (a false-positive
    # "columns missing from SQL" error). Distinguish the two shapes by inspecting the
    # nearest preceding non-whitespace character: a genuine CTE-position macro always
    # immediately follows the closing ``)`` of the previous CTE's body, whereas a macro
    # used as a function argument follows an opening ``(`` or a sibling-argument ``,``.
    def _replace_trailing_comma_macro(m: re.Match[str]) -> str:
        prefix = rendered[: m.start()].rstrip()
        if prefix.endswith(")"):
            return ", __jinja_cte__ as (select 1),"
        return m.group(0)  # function-argument position — leave the bare placeholder as-is

    rendered = re.sub(
        r"(?m)^[^\S\r\n]*(?:__macro__|__undefined__)[^\S\r\n]*,[^\S\r\n]*$",
        _replace_trailing_comma_macro,
        rendered,
    )
    # Block-level macro injections (macros that inject CTE SQL fragments) render as
    # "__macro__" which occupies a statement-level position where a string literal
    # is invalid SQL.  Replace standalone __macro__ / __undefined__ lines with SQL comments.
    rendered = re.sub(r"(?m)^[^\S\r\n]*(?:__macro__|__undefined__)[^\S\r\n]*$", "/* __jinja_macro__ */", rendered)
    # Collapse any broken column expressions (same post-processing as regex path).
    rendered = _collapse_broken_column_expressions(rendered)

    return rendered, ref_names, source_names, ref_placeholder_map, source_placeholder_map


# ---------------------------------------------------------------------------
# Jinja stripping (regex fallback)
# ---------------------------------------------------------------------------

# Replace {{ ref('model_name') }} with ref_model_name (a valid SQL identifier)
_REF_RE = re.compile(r"\{\{\s*ref\s*\(\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}")
# Replace {{ source('schema', 'table') }} with source_schema_table
_SOURCE_RE = re.compile(r"\{\{\s*source\s*\(\s*['\"]([^'\"]+)['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}")
# The dbt source live_raw_rows (macros/raw_delete_filter.sql) reads its raw table from.
LIVE_RAW_ROWS_SOURCE_NAME = "ol_warehouse_raw_data"
# Replace {{ live_raw_rows('table'[, relation]) }} with a select from the source placeholder
_LIVE_RAW_ROWS_RE = re.compile(r"\{\{\s*live_raw_rows\s*\(\s*['\"]([^'\"]+)['\"][^}]*\)\s*\}\}")
# Replace {{ config(...) }} blocks — may be multiline, strip entirely
_CONFIG_RE = re.compile(r"\{\{\s*config\s*\(.*?\)\s*\}\}", re.DOTALL)
# Replace {{ duckdb_init() }} and similar zero-arg macro calls
_MACRO_CALL_RE = re.compile(r"\{\{\s*\w+\s*\(\s*\)\s*\}\}")
# Replace {{ var('x') }} and {{ var('x', 'default') }}
_VAR_RE = re.compile(r"\{\{\s*var\s*\(.*?\)\s*\}\}", re.DOTALL)
# Replace remaining {{ ... }} blocks with a placeholder string literal
_JINJA_BLOCK_RE = re.compile(r"\{\{.*?\}\}", re.DOTALL)
# Strip {%- ... -%} / {% ... %} control blocks
_JINJA_CONTROL_RE = re.compile(r"\{%-?.*?-?%\}", re.DOTALL)

# Block-level macro injection: {{ macro_call(...) }} that appears alone on its own line
# (e.g. ``{{ deduplicate_raw_table(...) }}`` injecting CTE SQL fragments between CTEs).
# These must be replaced with an SQL comment, NOT a string literal, because they occupy
# statement-level positions where a string literal is invalid SQL.
# This regex is applied before _JINJA_BLOCK_RE so these are handled first.
_BLOCK_MACRO_RE = re.compile(r"(?m)^[^\S\r\n]*\{\{[^}]+\}\}[^\S\r\n]*$", re.DOTALL)

# Post-replacement cleanup: some macros embed partial SQL in their Jinja arguments,
# causing the {{ }} boundary to split a column expression.  After stripping, the
# __jinja__ placeholder is followed by orphaned SQL fragments (closing parens, CASE
# branches, etc.) before the actual column alias.
#
# Pattern detected: ", __jinja__" (no direct alias) + continuation SQL + ) as alias
# The alias MUST be the last token on its line (optionally followed by a SQL comment)
# to prevent treating type-casts like `) as array(varchar)` as a column alias.
#
# Example (stg__ocw__studio__postgres__websites_websitecontent.sql):
#   , __jinja__) as array (varchar)), ', '   <- orphaned tail (array(varchar) is a cast)
#   ) as course_level                        <- real alias, must be last token on its line
#
# The regex uses a tempered greedy token `(?:(?!<next_jinja_col>)[^\n]*\n){0,6}?` to
# avoid consuming past the next broken-column placeholder. The repeat count is
# capped (rather than unbounded `*?`) because a *bare* placeholder that never
# gets an alias at all — e.g. the same macro call repeated, unaliased, inside a
# GROUP BY list — has no real terminal to find. Left unbounded, the lazy search
# happily scans past the GROUP BY, the CTE's closing paren, and even a `select`
# keyword to seize on some unrelated downstream `) as alias`, corrupting the
# SQL by deleting everything in between. Real broken-macro tails (see the two
# test cases below) resolve within 1-4 lines, so a small bound safely covers
# genuine cases while making runaway cross-CTE matches structurally impossible:
# past the bound the regex simply fails to match and the bare placeholder is
# left as-is (a harmless unresolved identifier) instead of eating the file.
# Matches both ``__jinja__`` (regex path) and ``__macro__`` (Jinja2 path) placeholders.
_BROKEN_COL_PLACEHOLDER = r"(?:__jinja__|__macro__|__undefined__)"
_BROKEN_COL_RE = re.compile(
    rf"([ \t]*,[ \t]*){_BROKEN_COL_PLACEHOLDER}(?![ \t]+as\b)"  # column-sep + placeholder, no direct alias
    r"[^\n]*\n"  # rest of the first (broken) line
    rf"(?:(?![ \t]*,[ \t]*{_BROKEN_COL_PLACEHOLDER})[^\n]*\n){{0,6}}?"  # bounded continuation lines
    r"[ \t]*\)?[ \t]*as[ \t]+(\w+)[ \t]*(?:--[^\n]*)?(?:\n|$)",  # [)] as alias — must be last token on line.
    # The ')' is optional: a plain macro call (e.g. a UDF-style {{ macro(...) }})
    # followed by `as alias` alone on the next line has no stray tokens to
    # collapse, so the lazy loop must terminate there instead of overrunning
    # into an unrelated later `) as ...` several columns/CTEs downstream.
)


@dataclass
class JinjaStripResult:
    """Result of stripping Jinja from a SQL string."""

    clean_sql: str
    ref_names: list[str] = field(default_factory=list)
    """Model names from ``{{ ref(...) }}`` calls, in order of appearance."""
    source_names: list[str] = field(default_factory=list)
    """Source names from ``{{ source(...) }}`` calls, as ``"source_name.table_name"``."""
    ref_placeholder_map: dict[str, str] = field(default_factory=dict)
    """Maps the SQL placeholder identifier back to the original model name.

    e.g. ``{"ref_stg_users": "stg_users"}``
    """
    source_placeholder_map: dict[str, str] = field(default_factory=dict)
    """Maps the SQL placeholder identifier back to ``"source_name.table_name"``.

    e.g. ``{"source_ol_warehouse_raw_data_raw__users_user": "ol_warehouse_raw_data.raw__users_user"}``
    """
    macros_expanded: bool = False
    """True if the model was only macro calls and ``clean_sql`` is the SQL those macros produce."""


def _collapse_broken_column_expressions(sql: str) -> str:
    """Collapse broken column expressions left by macros that split SQL boundaries.

    Some macros embed partial SQL in their Jinja arguments so that the ``{{ }}``
    boundary falls *inside* a column expression.  After stripping the Jinja block,
    the ``__jinja__`` placeholder is followed by orphaned SQL (closing parens, CASE
    branches, cast keywords) before the real ``…) as alias``.

    This function iteratively replaces such patterns with ``__jinja__ as alias``,
    producing a clean column definition that sqlglot can parse.

    Example (before)::

        , __jinja__) as array (varchar)), ', '   <- orphaned tail on same line
        ) as course_level                        <- real alias

    Example (after)::

        , __jinja__ as course_level

    The repair only runs when the SQL is *actually* broken. A well-formed
    multi-line function call whose last argument is a macro placeholder —
    ``if(cond, a, __macro__) as alias`` spanning several lines — parses cleanly,
    and the ``, __macro__`` there is a function argument, not a split column. The
    ``) as alias`` tokens close the ``if(`` and carry the real alias; collapsing
    would delete that ``)`` and swallow the alias into the function, dropping the
    output column. So we skip the collapse entirely when the input already parses.
    """
    # Fast path: the parse gate below is a full sqlglot parse, so only pay for it
    # when the broken-column shape (`, __placeholder__ … ) as alias`) is actually
    # present. The overwhelming majority of models never match, so they skip both
    # the parse and the collapse on a single cheap regex search.
    if not _BROKEN_COL_RE.search(sql):
        return sql
    # The shape is present but may be a well-formed multi-line function call that
    # merely looks like it — only repair when the SQL genuinely does not parse.
    if _parses_cleanly(sql):
        return sql

    def _replace(m: re.Match[str]) -> str:
        return f"{m.group(1)}__jinja__ as {m.group(2)}\n"

    # Apply iteratively to handle multiple broken columns (each pass fixes one).
    prev = None
    while prev != sql:
        prev = sql
        sql = _BROKEN_COL_RE.sub(_replace, sql)
    return sql


def _parses_cleanly(sql: str) -> bool:
    """Return True if *sql* parses under Trino without raising a syntax error."""
    try:
        sqlglot.parse(sql, dialect="trino", error_level=sqlglot.ErrorLevel.RAISE)
    except Exception:  # noqa: BLE001 — any parse error means "not clean"
        return False
    return True


def strip_jinja(sql: str, macro_sources: MacroSources | None = None) -> JinjaStripResult:
    """Process Jinja in *sql* and return a :class:`JinjaStripResult`.

    A model whose whole body is macro calls renders to placeholders alone, which
    leaves nothing to parse. When *macro_sources* is given, such a model is
    rendered again with the project's macros expanded. Every other model keeps
    the placeholder rendering, so the expansion cannot change how it parses.

    **Primary path**: Jinja2 rendering with :class:`_SqlSafeUndefined`.  This
    properly evaluates ``{% if %}`` / ``{% for %}`` control blocks rather than
    simply stripping them, producing SQL that represents one valid execution path.

    **Fallback**: Regex-based stripping is used when Jinja2 rendering raises a
    ``TemplateError`` (e.g. syntax errors from unusual Jinja constructs in the
    wild).  The fallback produces a ``clean_sql`` where all ``{% ... %}`` blocks
    are stripped and ``{{ ... }}`` blocks are replaced with placeholder tokens.

    In both cases the returned ``clean_sql`` is valid SQL (modulo Trino dialect
    quirks) and can be handed to sqlglot.  The placeholder maps allow callers to
    reverse-look-up which original ``ref()`` or ``source()`` a parsed identifier
    came from.
    """
    try:
        rendered, ref_names, source_names, ref_placeholder_map, source_placeholder_map = _render_jinja(sql)
        macros_expanded = False
        if macro_sources is not None and (_is_only_macro_calls(rendered) or _MACRO_SELECT_LIST_RE.search(rendered)):
            try:
                rendered, ref_names, source_names, ref_placeholder_map, source_placeholder_map = _render_jinja(
                    sql, macro_sources
                )
                macros_expanded = not _is_only_macro_calls(rendered)
            except Exception:  # noqa: BLE001, S110 — a macro needing a real dbt context; keep the placeholders
                pass
        return JinjaStripResult(
            clean_sql=rendered,
            ref_names=ref_names,
            source_names=source_names,
            ref_placeholder_map=ref_placeholder_map,
            source_placeholder_map=source_placeholder_map,
            macros_expanded=macros_expanded,
        )
    except jinja2.TemplateError:
        pass

    return _strip_jinja_regex(sql)


def _strip_jinja_regex(sql: str) -> JinjaStripResult:
    """Regex-based Jinja stripping — fallback when Jinja2 rendering fails."""
    ref_names: list[str] = []
    source_names: list[str] = []
    ref_placeholder_map: dict[str, str] = {}
    source_placeholder_map: dict[str, str] = {}

    def _replace_ref(m: re.Match[str]) -> str:
        name = m.group(1)
        ref_names.append(name)
        placeholder = f"ref_{_to_identifier(name)}"
        ref_placeholder_map[placeholder] = name
        return placeholder

    def _replace_source(m: re.Match[str]) -> str:
        schema, table = m.group(1), m.group(2)
        source_key = f"{schema}.{table}"
        source_names.append(source_key)
        placeholder = f"source_{_to_identifier(schema)}_{_to_identifier(table)}"
        source_placeholder_map[placeholder] = source_key
        return placeholder

    def _replace_live_raw_rows(m: re.Match[str]) -> str:
        table = m.group(1)
        source_key = f"{LIVE_RAW_ROWS_SOURCE_NAME}.{table}"
        placeholder = f"source_{_to_identifier(LIVE_RAW_ROWS_SOURCE_NAME)}_{_to_identifier(table)}"
        if source_key not in source_names:
            source_names.append(source_key)
        source_placeholder_map[placeholder] = source_key
        return f"select * from {placeholder}"  # noqa: S608 — offline placeholder SQL, never executed

    cleaned = _CONFIG_RE.sub("", sql)
    cleaned = _JINJA_CONTROL_RE.sub("", cleaned)
    cleaned = _REF_RE.sub(_replace_ref, cleaned)
    cleaned = _SOURCE_RE.sub(_replace_source, cleaned)
    cleaned = _LIVE_RAW_ROWS_RE.sub(_replace_live_raw_rows, cleaned)
    # All Jinja replacements use UNQUOTED identifiers so that templates that already have
    # surrounding SQL quotes (e.g. `like '{{ var("x") }}'`) produce valid SQL (the outer
    # quotes are preserved as string delimiters and the placeholder becomes the content).
    # Using quoted replacements would turn `'{{ x }}'` into `''__jinja__''` (invalid SQL).
    cleaned = _VAR_RE.sub("__var__", cleaned)
    cleaned = _MACRO_CALL_RE.sub("__macro__", cleaned)
    # Block-level macros (CTE-injecting) must become comments, not string literals.
    cleaned = _BLOCK_MACRO_RE.sub("/* __jinja_macro__ */", cleaned)
    cleaned = _JINJA_BLOCK_RE.sub("__jinja__", cleaned)
    # Collapse broken column expressions where a macro splits a SQL column boundary.
    cleaned = _collapse_broken_column_expressions(cleaned)
    return JinjaStripResult(
        clean_sql=cleaned,
        ref_names=ref_names,
        source_names=source_names,
        ref_placeholder_map=ref_placeholder_map,
        source_placeholder_map=source_placeholder_map,
    )


def _to_identifier(name: str) -> str:
    """Convert an arbitrary string to a safe SQL identifier fragment."""
    return re.sub(r"[^a-zA-Z0-9_]", "_", name)


# ---------------------------------------------------------------------------
# Column extraction
# ---------------------------------------------------------------------------


@dataclass
class ParsedModel:
    """Result of parsing a single dbt SQL model."""

    name: str
    output_columns: set[str] = field(default_factory=set)
    """Column names produced by this model's final SELECT."""
    refs: list[str] = field(default_factory=list)
    """Model names referenced via {{ ref(...) }}."""
    source_refs: list[str] = field(default_factory=list)
    """Source references via {{ source(...) }}."""
    has_star: bool = False
    """True if the outermost SELECT contains an unresolved SELECT *."""
    star_resolved: bool = False
    """True if a SELECT * was present but successfully expanded via CTE or registry analysis."""
    star_source: str = ""
    """Name of the relation the unresolved * draws from (CTE, ref placeholder, or table)."""
    ref_placeholder_map: dict[str, str] = field(default_factory=dict)
    """Maps SQL placeholder identifier → original model name (e.g. ``"ref_stg_users" → "stg_users"``)."""
    source_placeholder_map: dict[str, str] = field(default_factory=dict)
    """Maps SQL placeholder identifier → ``"source_name.table_name"``."""
    parse_error: str | None = None
    """Non-None if sqlglot could not parse the SQL."""
    compiled_path: Path | None = None
    """Path to the model's fresh compiled SQL file, if any. The columns come from
    it unless the model is only macro calls (see :func:`parse_model_file`)."""
    source_path: Path | None = None
    """Path to the raw (Jinja) SQL source file."""
    compiled_stale: bool = False
    """True if a compiled counterpart existed but was older than the raw source,
    so raw parsing was used instead (the compiled SQL would have been out of date)."""
    macro_sources: MacroSources | None = field(default=None, repr=False, compare=False)
    """The project macros the model was parsed with, so a later re-read of its raw
    SQL renders the same way."""


def _extract_select_columns(select: exp.Select) -> tuple[set[str], bool]:
    """Return ``(column_aliases, has_star)`` from a SELECT expression."""
    cols: set[str] = set()
    has_star = False
    for expr in select.expressions:
        if isinstance(expr, exp.Star):
            has_star = True
        elif isinstance(expr, exp.Column) and isinstance(expr.this, exp.Star):
            # table.* pattern — treat as a star that needs resolution
            has_star = True
        elif isinstance(expr, exp.Alias):
            cols.add(expr.alias.lower())
        elif isinstance(expr, exp.Column):
            # bare column reference with no alias — use the column name
            cols.add(expr.name.lower())
        elif hasattr(expr, "alias") and expr.alias:
            cols.add(expr.alias.lower())
    return cols, has_star


def _build_cte_column_map(parsed: exp.Expression) -> dict[str, tuple[set[str], bool, str]]:
    """Build a map of CTE alias -> ``(columns, has_star, star_source)`` for all CTEs.

    Iterates CTEs in definition order so later CTEs can reference earlier ones.
    Works for both ``exp.Select`` (sqlglot's representation of ``WITH … SELECT``)
    and ``exp.With`` nodes.

    Handles three CTE body types:

    * ``exp.Select`` — standard SELECT; columns extracted directly.
    * ``exp.Union`` — UNION ALL / UNION model; the *leftmost* SELECT branch is used
      to derive column names (all branches must share the same schema).
    * Anything else — skipped (no column info available).

    A CTE whose own SELECT * draws from another already-resolved CTE is expanded
    inline so that downstream CTEs (and the outermost SELECT) can in turn resolve
    their stars through it.

    ``star_source`` is the name of the relation that an unresolved CTE star draws
    from, enabling callers to trace passthrough CTE chains back to the original
    ref/source placeholder.
    """
    cte_cols: dict[str, tuple[set[str], bool, str]] = {}

    for cte in parsed.find_all(exp.CTE):
        cte_name = cte.alias.lower()
        cte_query = cte.args.get("this")

        # Resolve the representative SELECT for this CTE body.
        if isinstance(cte_query, exp.Select):
            cte_select: exp.Select | None = cte_query
        elif isinstance(cte_query, exp.Union):
            # UNION ALL / UNION: take the leftmost branch as the authoritative schema.
            cte_select = _leftmost_select_from_union(cte_query)
        else:
            continue

        if cte_select is None:
            continue

        cols, has_star = _extract_select_columns(cte_select)
        if has_star:
            # Try to resolve the star from an already-processed CTE
            resolved, still_star = _try_resolve_star(cte_select, cte_cols)
            if not still_star:
                cte_cols[cte_name] = (cols | resolved, False, "")
                continue
        star_src = _get_star_source(cte_select) if has_star else ""
        cte_cols[cte_name] = (cols, has_star, star_src)

    return cte_cols


def _try_resolve_star(
    select: exp.Select,
    cte_cols: dict[str, tuple[set[str], bool, str]],
) -> tuple[set[str], bool]:
    """Attempt to expand SELECT * by resolving the source from *cte_cols*.

    Returns ``(columns, has_unresolved_star)``.  When the star's source is a
    known CTE with fully resolved columns, returns those columns and False.
    Otherwise returns an empty set and True.

    Also handles ``SELECT * FROM (VALUES …) AS alias (col1, col2, …)`` by
    extracting the column names from the subquery alias list.
    """
    from_clause = select.args.get("from_")
    if from_clause is None:
        return set(), True

    # VALUES inline table: SELECT * FROM (VALUES …) AS alias (col1, col2)
    # sqlglot represents this as a Values node directly under From (not wrapped in Subquery).
    values_node = from_clause.find(exp.Values)
    if values_node is not None:
        alias_node = from_clause.find(exp.TableAlias)
        if alias_node is not None:
            alias_cols = alias_node.args.get("columns") or []
            if alias_cols:
                return {c.name.lower() for c in alias_cols if hasattr(c, "name")}, False

    # VALUES subquery: SELECT * FROM (VALUES …) AS alias (col1, col2)
    # sqlglot represents this as a Subquery whose alias has a columns list.
    subquery = from_clause.find(exp.Subquery)
    if subquery is not None:
        alias_node = subquery.args.get("alias")
        if alias_node is not None:
            alias_cols = alias_node.args.get("columns") or []
            if alias_cols:
                return {c.name.lower() for c in alias_cols if hasattr(c, "name")}, False

    # Gather FROM source + any JOINs
    joins = select.args.get("joins") or []
    source_tables: list[str] = []
    from_table = from_clause.find(exp.Table)
    if from_table:
        source_tables.append(from_table.alias_or_name.lower())
    for join in joins:
        jt = join.find(exp.Table)
        if jt:
            source_tables.append(jt.alias_or_name.lower())

    # Single-source SELECT *: attempt expansion from a known CTE
    if len(source_tables) == 1:
        source_name = source_tables[0]
        if source_name in cte_cols:
            resolved_cols, cte_has_star, _src = cte_cols[source_name]
            if not cte_has_star:
                return resolved_cols, False

    # Multi-source or unknown source — cannot safely expand
    return set(), True


def _outermost_select(parsed: exp.Expression) -> exp.Select | None:
    """Return the outermost SELECT from a parsed expression.

    Handles four cases:
    - Plain ``exp.Select`` (most models): returned directly.
    - ``exp.Select`` with embedded CTEs (``WITH … SELECT`` parsed as Select): returned directly.
    - ``exp.With`` whose body is a Select or Union (some dialect variations).
    - ``exp.Union`` chains (UNION ALL models): traverse the chain to the leftmost Select.

    Fallback: walk the entire tree looking for the first Select that is NOT directly
    inside a CTE (i.e., it is the main query body, not a CTE body).
    """
    if isinstance(parsed, exp.Select):
        return parsed

    if isinstance(parsed, exp.With):
        body = parsed.this  # The SELECT/UNION body attached to the WITH clause
        if isinstance(body, exp.Select):
            return body
        if isinstance(body, exp.Union):
            # Take the leftmost branch of the UNION as representative
            sel = _leftmost_select_from_union(body)
            if sel:
                return sel
        # Fallback: With.this is None (sqlglot parse quirk) — find the first
        # Select whose parent is not a CTE
        return _first_non_cte_select(parsed)

    if isinstance(parsed, exp.Union):
        sel = _leftmost_select_from_union(parsed)
        if sel:
            return sel
        return _first_non_cte_select(parsed)

    return None


def _leftmost_select_from_union(union: exp.Union) -> exp.Select | None:
    """Traverse a Union chain and return the leftmost leaf Select."""
    node: exp.Expression = union
    while isinstance(node, exp.Union):
        node = node.this  # Walk left
    return node if isinstance(node, exp.Select) else None


def _first_non_cte_select(root: exp.Expression) -> exp.Select | None:
    """Return the first Select node whose immediate parent is NOT a CTE."""
    for node in root.walk():
        if isinstance(node, exp.Select) and not isinstance(node.parent, exp.CTE):
            return node
    return None


def _nearest_enclosing_select(node: exp.Expression) -> exp.Select | None:
    """Return the closest ``Select`` ancestor of *node*, or None if it has none.

    Used to tell whether a column lives directly in a given SELECT or inside one
    of its nested subqueries — a column in ``where x in (select y from ...)`` has
    the inner query as its nearest enclosing Select, not the outer one.
    """
    parent = node.parent
    while parent is not None:
        if isinstance(parent, exp.Select):
            return parent
        parent = parent.parent
    return None


def _get_star_source(select: exp.Select) -> str:
    """Return the alias-or-name of the relation the outermost SELECT * draws from."""
    from_clause = select.args.get("from_")
    if from_clause is None:
        return ""
    table = from_clause.find(exp.Table)
    return table.alias_or_name.lower() if table else ""


def _resolve_star_source_through_ctes(
    star_source: str,
    cte_cols: dict[str, tuple[set[str], bool, str]],
) -> str:
    """Walk through thin passthrough CTEs to find the ultimate star source.

    Some models have a CTE that is just ``SELECT * FROM ref_<upstream>`` and
    then the final SELECT does ``SELECT * FROM that_cte``.  The outermost
    ``star_source`` is the CTE name, but for registry-based resolution we
    need the actual ref/source placeholder.

    Follows the chain up to 20 hops; returns the first source that is NOT
    itself a passthrough CTE (i.e., a ref/source placeholder or a CTE with
    explicit columns).
    """
    seen: set[str] = set()
    current = star_source
    for _ in range(20):
        if current in seen:
            break
        seen.add(current)
        entry = cte_cols.get(current)
        if entry is None:
            # Not a known CTE — it's an external table/ref/source placeholder
            break
        _cols, still_star, inner_src = entry
        if not still_star:
            # This CTE resolved; the chain stops here (use current CTE as source)
            break
        if not inner_src or inner_src == current:
            break
        # Passthrough: this CTE's own star draws from inner_src → follow it
        current = inner_src
    return current


def expand_star_with_schema(
    clean_sql: str,
    ref_placeholder_map: dict[str, str],
    source_placeholder_map: dict[str, str],
    upstream_columns: dict[str, set[str]],
) -> set[str] | None:
    """Expand an unresolved ``SELECT *`` using sqlglot's ``qualify()`` optimizer.

    The hand-rolled CTE heuristics (:func:`_try_resolve_star`) resolve a star only
    when it draws from a single known CTE/ref. Stars that chain through a UNION or
    a multi-source CTE — e.g. ``select * from combined`` where ``combined`` unions
    two ``select * from {{ ref(...) }}`` CTEs — are left unresolved. ``qualify()``
    expands ``*`` through arbitrary CTE chains given an external schema, closing
    that gap.

    *upstream_columns* maps a ref model name (``"int__mitxpro__programs"``) or a
    source key (``"source_name.table_name"``) to its known columns. A sqlglot
    schema is built by translating those to the ``ref_``/``source_`` placeholder
    identifiers that :func:`strip_jinja` emits into *clean_sql*.

    Returns the expanded outermost-SELECT column set, or ``None`` when no upstream
    schema is known, ``qualify()`` raises, or a star survives in the *outermost
    projection* after expansion (an incomplete schema — reporting the partial set
    would be a silent under-count).

    The guard is deliberately scoped to the outermost projection, not the whole
    tree. The result column *names* are exactly that projection: an explicit outer
    ``select a, b`` is authoritative regardless of any unexpanded ``*`` in an inner
    subquery, and an outer ``select *`` over a UNION takes its names from the
    leftmost (schema-matched) branch by SQL set-operation semantics. So a ``*`` that
    survives only inside an inner CTE/UNION branch cannot change the returned names,
    and rejecting on it would wrongly drop a fully-known outer column set.
    """
    schema: dict[str, object] = {}
    for placeholder, model_name in ref_placeholder_map.items():
        cols = upstream_columns.get(model_name)
        if cols:
            schema[placeholder] = {col.lower(): "VARCHAR" for col in cols}
    for placeholder, source_key in source_placeholder_map.items():
        cols = upstream_columns.get(source_key)
        if cols:
            schema[placeholder] = {col.lower(): "VARCHAR" for col in cols}
    if not schema:
        return None

    try:
        statements = sqlglot.parse(clean_sql, dialect="trino", error_level=sqlglot.ErrorLevel.IGNORE)
        ast = next((s for s in reversed(statements) if s is not None), None)
        if ast is None:
            return None
        qualified = qualify(ast, schema=schema, dialect="trino", validate_qualify_columns=False)
    except Exception:  # noqa: BLE001 — any parse/optimizer failure means "can't resolve"
        return None

    select = _outermost_select(qualified)
    if select is None:
        return None

    cols_out: set[str] = set()
    for expr in select.expressions:
        if isinstance(expr, exp.Star) or (isinstance(expr, exp.Column) and isinstance(expr.this, exp.Star)):
            return None  # a star survived — schema was incomplete; do not report a partial set
        name = expr.alias_or_name
        if name and name != "*":
            cols_out.add(name.lower())
    return cols_out or None


def resolve_star_columns(parsed: ParsedModel, upstream_columns: dict[str, set[str]]) -> set[str] | None:
    """Best-effort ``SELECT *`` expansion for *parsed* via :func:`expand_star_with_schema`.

    Re-derives placeholder-form SQL from the raw source (compiled SQL uses physical
    relation names that don't match the ``ref_``/``source_`` placeholder schema),
    then delegates to :func:`expand_star_with_schema`. Returns ``None`` when the
    model has no unresolved star or its raw SQL is unavailable.
    """
    if not parsed.has_star:
        return None
    sql_path = parsed.source_path
    if sql_path is None or not sql_path.exists():
        return None
    stripped = strip_jinja(sql_path.read_text(), parsed.macro_sources)
    return expand_star_with_schema(
        stripped.clean_sql,
        stripped.ref_placeholder_map,
        stripped.source_placeholder_map,
        upstream_columns,
    )


def parse_model_sql(name: str, sql: str, macro_sources: MacroSources | None = None) -> ParsedModel:
    """Parse *sql* content for model *name* and extract column metadata."""
    stripped = strip_jinja(sql, macro_sources)
    result = ParsedModel(
        name=name,
        macro_sources=macro_sources,
        refs=stripped.ref_names,
        source_refs=stripped.source_names,
        ref_placeholder_map=stripped.ref_placeholder_map,
        source_placeholder_map=stripped.source_placeholder_map,
    )

    try:
        statements = sqlglot.parse(stripped.clean_sql, dialect="trino", error_level=sqlglot.ErrorLevel.IGNORE)
    except Exception as exc:  # noqa: BLE001
        result.parse_error = str(exc)
        return result

    # Take the last non-None statement (handles multiple statements)
    parsed = next((s for s in reversed(statements) if s is not None), None)
    if parsed is None:
        result.parse_error = "No parseable SQL statements found"
        return result

    # Build CTE column map first so we can expand SELECT * where possible
    cte_cols = _build_cte_column_map(parsed)

    select = _outermost_select(parsed)
    if select is None:
        result.parse_error = f"Could not find outermost SELECT in {name}"
        return result

    cols, has_star = _extract_select_columns(select)

    if has_star:
        # Merge any explicit aliases alongside the star with the resolved star cols
        resolved_star, still_unresolved = _try_resolve_star(select, cte_cols)
        if not still_unresolved:
            result.output_columns = cols | resolved_star
            result.has_star = False
            result.star_resolved = True
        else:
            # Record that star is present and from which source.
            # If the direct source is a passthrough CTE, trace it back to the
            # actual ref/source placeholder so registry-based resolution works.
            raw_src = _get_star_source(select)
            result.output_columns = cols  # explicit aliases alongside * (rare but valid)
            result.has_star = True
            result.star_source = _resolve_star_source_through_ctes(raw_src, cte_cols)
    else:
        result.output_columns = cols
        result.has_star = False

    return result


def parse_model_file(
    path: Path, compiled_dir: Path | None = None, macro_sources: MacroSources | None = None
) -> ParsedModel:
    """Parse a dbt model `.sql` file.

    When *compiled_dir* is provided and a compiled counterpart exists, uses the
    fully-rendered (Jinja-free) SQL from ``target/compiled/`` for accurate column
    extraction.  Refs and sources are always parsed from the raw SQL via
    :func:`strip_jinja` so that lineage information is available even when using
    compiled SQL (compiled SQL uses physical relation names, not ``ref_*`` prefixes).

    Falls back to raw SQL parsing with Jinja stripping otherwise. A compiled
    counterpart is used only when it is at least as new as the raw source; a
    stale compiled file (raw edited after the last ``dbt compile``) is ignored
    in favour of raw parsing, so a column removed after compiling is not masked
    by yesterday's compiled SQL. The result's ``compiled_stale`` flag records
    when this happened.
    """
    raw_sql = path.read_text()

    if compiled_dir is not None:
        compiled_sql, compiled_path = _find_compiled_sql(path.stem, compiled_dir)
        if compiled_sql is not None and compiled_path is not None and _compiled_is_fresh(compiled_path, path):
            jinja_result = strip_jinja(raw_sql, macro_sources)
            if jinja_result.macros_expanded:
                # A macro-only model's columns live in the macro files, so its own
                # mtime says nothing about whether the compiled SQL is current:
                # editing the macro leaves the model file untouched. Take the
                # columns from the expanded raw SQL, which always reflects the
                # macros on disk.
                expanded = parse_model_sql(path.stem, raw_sql, macro_sources)
                if expanded.parse_error is None:
                    expanded.source_path = path
                    expanded.compiled_path = compiled_path
                    return expanded
            # Column extraction from compiled SQL (accurate, Jinja-free).
            result = _parse_clean_sql(path.stem, compiled_sql)
            result.compiled_path = compiled_path
            result.source_path = path
            # Lineage (refs/sources) must come from the raw SQL because compiled
            # SQL replaces {{ ref('x') }} with physical relation names that have no
            # reliable 'ref_' prefix convention.
            result.macro_sources = macro_sources
            result.refs = jinja_result.ref_names
            result.source_refs = jinja_result.source_names
            result.ref_placeholder_map = jinja_result.ref_placeholder_map
            result.source_placeholder_map = jinja_result.source_placeholder_map
            return result

        result = parse_model_sql(path.stem, raw_sql, macro_sources)
        result.source_path = path
        # A compiled file existed but was older than the raw source — record that
        # we fell back to raw so callers can prompt for a recompile.
        result.compiled_stale = compiled_sql is not None
        return result

    result = parse_model_sql(path.stem, raw_sql, macro_sources)
    result.source_path = path
    return result


def _compiled_is_fresh(compiled_path: Path, raw_path: Path) -> bool:
    """Return True if *compiled_path* is at least as new as *raw_path*.

    A compiled file older than its raw source is stale: it reflects a previous
    ``dbt compile`` and can hide a column added/removed since. If either mtime
    cannot be read, assume fresh (preserve the prior always-use-compiled
    behaviour rather than silently degrading to raw).
    """
    try:
        return compiled_path.stat().st_mtime >= raw_path.stat().st_mtime
    except OSError:
        return True


def _find_compiled_sql(model_name: str, compiled_dir: Path) -> tuple[str | None, Path | None]:
    """Search *compiled_dir* recursively for ``model_name.sql`` and return its content."""
    matches = list(compiled_dir.rglob(f"{model_name}.sql"))
    if matches:
        p = matches[0]
        return p.read_text(), p
    return None, None


def _parse_clean_sql(name: str, sql: str) -> ParsedModel:
    """Parse already-rendered (Jinja-free) SQL and return a :class:`ParsedModel`.

    Unlike :func:`parse_model_sql`, this path skips Jinja stripping entirely.
    Used when compiled SQL from ``target/compiled/`` is available.
    """
    result = ParsedModel(name=name)
    try:
        statements = sqlglot.parse(sql, dialect="trino", error_level=sqlglot.ErrorLevel.IGNORE)
    except Exception as exc:  # noqa: BLE001
        result.parse_error = str(exc)
        return result

    parsed = next((s for s in reversed(statements) if s is not None), None)
    if parsed is None:
        result.parse_error = "No parseable SQL statements found"
        return result

    # Note: refs/sources are NOT populated here.  Compiled SQL uses physical
    # relation names (no `ref_`/`source_` prefix), so lineage information must
    # come from strip_jinja() on the raw SQL — see parse_model_file().

    cte_cols = _build_cte_column_map(parsed)
    select = _outermost_select(parsed)
    if select is None:
        result.parse_error = f"Could not find outermost SELECT in {name}"
        return result

    cols, has_star = _extract_select_columns(select)
    if has_star:
        resolved_star, still_unresolved = _try_resolve_star(select, cte_cols)
        if not still_unresolved:
            result.output_columns = cols | resolved_star
            result.star_resolved = True
        else:
            raw_src = _get_star_source(select)
            result.output_columns = cols
            result.has_star = True
            result.star_source = _resolve_star_source_through_ctes(raw_src, cte_cols)
    else:
        result.output_columns = cols

    return result


def find_compiled_dir(dbt_dir: Path) -> Path | None:
    """Return the ``target/compiled/<project_name>/models`` directory if it exists."""
    target = dbt_dir / "target" / "compiled"
    if not target.is_dir():
        return None
    # Find the first project sub-directory (e.g. open_learning)
    for candidate in target.iterdir():
        models_dir = candidate / "models"
        if candidate.is_dir() and models_dir.is_dir():
            return models_dir
    return None


def parse_model_sql_at_content(name: str, sql_content: str, macro_sources: MacroSources | None = None) -> ParsedModel:
    """Parse SQL content (e.g., from git show) for the named model.

    *macro_sources* must be the macros of the same revision as *sql_content*.
    """
    return parse_model_sql(name, sql_content, macro_sources)


def _has_foreign_relation(select: exp.Select, passthrough_aliases: set[str]) -> bool:
    """Whether *select* reads (FROM or JOIN) any relation besides the ref's passthroughs.

    A derived table or an UNNEST is foreign too: it brings column names of its own.
    """
    from_clause = select.args.get("from_")
    relations = [from_clause.this] if from_clause is not None else []
    relations += [join.this for join in select.args.get("joins") or []]
    return any(
        not (isinstance(relation, exp.Table) and relation.name.lower() in passthrough_aliases) for relation in relations
    )


def _foreign_relation_columns(select: exp.Select, passthrough_aliases: set[str]) -> set[str] | None:
    """Column names *select*'s non-passthrough relations produce, or ``None`` if unknown.

    ``unnest(...) as t(col)`` produces ``col``; a derived table produces its projections
    (or its alias's column list). Any other relation (a table, a ``select *`` subquery)
    can produce any name, so its columns are unknown.
    """
    from_clause = select.args.get("from_")
    relations = [from_clause.this] if from_clause is not None else []
    relations += [join.this for join in select.args.get("joins") or []]
    produced: set[str] = set()
    for relation in relations:
        if isinstance(relation, exp.Table) and relation.name.lower() in passthrough_aliases:
            continue
        alias_columns = [name.lower() for name in relation.alias_column_names]
        if alias_columns:
            produced.update(alias_columns)
        elif isinstance(relation, exp.Subquery) and isinstance(relation.this, exp.Select) and not relation.this.is_star:
            produced.update(name.lower() for name in relation.this.named_selects)
        else:
            return None
    return produced


def _selects_star_outside_passthrough_cte(
    select: exp.Expr,
    aliases: set[str],
    passthrough_aliases: set[str],
) -> bool:
    """Whether *select* projects ``*`` or ``<alias>.*`` and is not a passthrough CTE body.

    A passthrough CTE's ``*`` is already followed by name (its columns are read as
    ``cte.col``); any other star forwards the upstream's columns somewhere the
    column-read passes cannot see.
    """
    if not isinstance(select, exp.Select):
        return False
    has_star = any(
        isinstance(e, exp.Star)
        or (isinstance(e, exp.Column) and isinstance(e.this, exp.Star) and e.table.lower() in aliases)
        for e in select.expressions
    )
    if not has_star:
        return False
    body: exp.Expr = select
    while isinstance(body.parent, exp.SetOperation):
        body = body.parent
    return not (isinstance(body.parent, exp.CTE) and body.parent.alias_or_name.lower() in passthrough_aliases)


def get_columns_read_from_ref(
    downstream_parsed: ParsedModel,
    upstream_name: str,
) -> set[str] | None:
    """Find columns a downstream model reads from an upstream model ref.

    Uses two detection passes:

    1. **Qualified refs** — ``alias.col_name`` where ``alias`` is a passthrough
       CTE alias (or the ref placeholder itself).
    2. **Unqualified refs** — bare ``col_name`` inside a SELECT or WHERE clause
       whose only FROM source is a passthrough alias with no joins to other
       tables.  This covers the dominant dbt CTE pattern::

           with src as (select * from {{ ref('upstream') }})
           select col_a, col_b from src where col_c > 0

    Returns the set of column names read from the upstream, or ``None`` if the
    SQL is unavailable or the upstream model is not referenced.
    """
    if upstream_name not in downstream_parsed.refs:
        return None

    ref_placeholder = next(
        (k for k, v in downstream_parsed.ref_placeholder_map.items() if v == upstream_name),
        None,
    )
    if ref_placeholder is None:
        return None

    # Always use the raw (Jinja) SQL source for column-read analysis.
    # Compiled SQL replaces {{ ref('x') }} with physical relation names that have
    # no reliable connection to the ref_placeholder_map keys — the placeholder
    # names (e.g. ref_stg_users) only appear in the Jinja-rendered raw SQL.
    sql_path = downstream_parsed.source_path or downstream_parsed.compiled_path
    if sql_path is None or not sql_path.exists():
        return None

    try:
        raw_sql = sql_path.read_text()
        clean_sql = strip_jinja(raw_sql, downstream_parsed.macro_sources).clean_sql

        stmts = sqlglot.parse(clean_sql, dialect="trino", error_level=sqlglot.ErrorLevel.IGNORE)
        parsed_sql = next((s for s in reversed(stmts) if s is not None), None)
        if parsed_sql is None:
            return None
    except Exception:  # noqa: BLE001
        return None

    # Build the set of passthrough CTE aliases: the ref placeholder itself plus
    # any CTE that does SELECT * from another passthrough alias.
    # Also track explicit column aliases that each passthrough CTE ADDS on top of
    # the upstream's * — these are computed by the CTE itself (e.g. ROW_NUMBER()
    # window functions, derived columns) and must NOT be attributed to the upstream.
    passthrough_aliases: set[str] = {ref_placeholder.lower()}
    passthrough_added_cols: dict[str, set[str]] = {}  # cte_name -> added aliases
    for cte in parsed_sql.find_all(exp.CTE):
        cte_name = cte.alias_or_name.lower()
        cte_query = cte.args.get("this")

        if isinstance(cte_query, exp.Select):
            cte_select: exp.Select | None = cte_query
        elif isinstance(cte_query, exp.Union):
            cte_select = _leftmost_select_from_union(cte_query)
        else:
            continue

        if cte_select is None:
            continue
        from_clause = cte_select.args.get("from_")
        if from_clause is None:
            continue
        # Only treat a CTE as a passthrough when its FROM is a direct table reference
        # (not a subquery like SELECT * FROM (SELECT ...) WHERE ...). Subquery-wrapped
        # CTEs add computed columns (e.g. ROW_NUMBER()) that shouldn't be attributed to
        # the upstream.
        from_source = from_clause.this
        if not isinstance(from_source, exp.Table):
            continue
        # Match the relation's name, not its alias: ``select * from ref_x as x`` passes ref_x through.
        if from_source.name.lower() in passthrough_aliases:
            # Check for a top-level SELECT * — use only top-level expressions to avoid
            # matching Star nodes nested inside COUNT(*) or similar aggregate calls.
            # Every star must forward only the upstream: ``<ref or its alias>.*``, or a
            # bare ``*`` with no join to another relation (whose columns it would also
            # carry). ``u.*, o.*`` forwards o's columns as well, so it is no passthrough.
            from_qualifiers = passthrough_aliases | {from_source.alias_or_name.lower()}
            joins_foreign = _has_foreign_relation(cte_select, passthrough_aliases)
            stars = [
                e
                for e in cte_select.expressions
                if isinstance(e, exp.Star) or (isinstance(e, exp.Column) and isinstance(e.this, exp.Star))
            ]
            has_top_level_star = bool(stars) and all(
                (not joins_foreign) if isinstance(e, exp.Star) else e.table.lower() in from_qualifiers for e in stars
            )
            if has_top_level_star:
                passthrough_aliases.add(cte_name)
                # Collect any explicit aliases this passthrough CTE adds beyond *.
                # Downstream selects referencing those aliases should not attribute
                # them to the upstream (they're computed inside this CTE).
                # Include nested aliases too: Jinja truncation can break multi-line
                # expressions (e.g. `if(cond, __macro__, null) as col`) and push the
                # alias inside the function subtree rather than at the top level.
                added: set[str] = set()
                for expr in cte_select.expressions:
                    if isinstance(expr, exp.Alias):
                        added.add(expr.alias.lower())
                        # Also capture any aliases nested inside (Jinja-collapsed exprs)
                        for nested in expr.find_all(exp.Alias):
                            if nested is not expr and nested.alias:
                                added.add(nested.alias.lower())
                    elif isinstance(expr, exp.Column) and isinstance(expr.this, exp.Star):
                        pass  # table.* — not an added alias
                    elif isinstance(expr, exp.Star):
                        pass  # bare * — not an added alias
                    elif isinstance(expr, exp.Column):
                        # Unaliased qualified column from a non-passthrough table — the
                        # column was adopted from a JOIN target, not inherited from the
                        # upstream ref.  Downstream refs to this column name must not be
                        # attributed back to the original upstream.
                        tbl = expr.args.get("table")
                        if tbl is not None:
                            qualifier = tbl.name.lower() if hasattr(tbl, "name") else str(tbl).lower()
                            if qualifier not in from_qualifiers:
                                added.add(expr.name.lower())
                    else:
                        if hasattr(expr, "alias") and expr.alias:
                            added.add(expr.alias.lower())
                        # Jinja collapse may place the alias inside a nested subtree
                        for nested in expr.find_all(exp.Alias):
                            if nested.alias:
                                added.add(nested.alias.lower())
                passthrough_added_cols[cte_name] = added

    # Aggregate all added-by-passthrough columns — any bare column ref matching one of
    # these names in a Pass 2 context is a CTE-computed column, not an upstream column.
    passthrough_computed: set[str] = set().union(*passthrough_added_cols.values()) if passthrough_added_cols else set()

    # Jinja placeholder tokens produced by strip_jinja for non-ref expressions;
    # these are not real column names and must be excluded from the result.
    jinja_placeholders = frozenset({"__macro__", "__jinja__", "__undefined__", "__var__"})

    cols_read: set[str] = set()

    # Through a passthrough CTE, skip columns that ANY passthrough CTE in the chain
    # added (not just the immediate CTE), since a column added two hops up is still not
    # from the upstream. Read from the ref itself, a column of that name is the ref's.
    ref_relation = ref_placeholder.lower()

    def _is_upstream_column(col_name: str, relation: str) -> bool:
        computed = passthrough_computed if relation != ref_relation else frozenset()
        return bool(col_name) and col_name != "*" and col_name not in jinja_placeholders | computed

    # Pass 1: qualified column refs — ``passthrough_alias.col_name``
    for col_node in parsed_sql.find_all(exp.Column):
        table = col_node.args.get("table")
        if table is None:
            continue
        table_name = table.name.lower() if hasattr(table, "name") else str(table).lower()
        if table_name in passthrough_aliases and _is_upstream_column(col_node.name.lower(), table_name):
            cols_read.add(col_node.name.lower())

    # Pass 1b: qualified refs through a table alias, e.g. ``program_courses.col`` from
    # ``from {{ ref('x') }} as program_courses``. A table alias is local to its SELECT
    # (one CTE may alias the ref ``p`` while another aliases a different table ``p``),
    # so resolve aliases per scope rather than adding them to passthrough_aliases.
    try:
        scopes = traverse_scope(parsed_sql)
    except Exception:  # noqa: BLE001 — unscopable SQL keeps the name-based passes above
        scopes = []
    for scope in scopes:
        relations = {
            alias.lower(): node.name.lower()
            for alias, (node, _source) in scope.selected_sources.items()
            if isinstance(node, exp.Table) and node.name.lower() in passthrough_aliases
        }
        if not relations:
            continue
        # A bare column beside a relation whose columns are unknown (e.g. ``select
        # user_pk, u.email from ref_x u join other o``) may be the ref's or the other's.
        # Dropping it would leave an incomplete read set that callers take as complete
        # (impact clears it as unread, key-regen skips its manifest fallback), so bail.
        if isinstance(scope.expression, exp.Select) and any(
            not col.table and _is_upstream_column(col.name.lower(), ref_relation) for col in scope.columns
        ):
            if _foreign_relation_columns(scope.expression, passthrough_aliases) is None:
                return None
        # A star over the ref and a joined relation (``select * from ref_x join other``)
        # forwards the ref's columns mixed with the other's, so the CTE is no passthrough
        # and reads through it are not followed. Without a join, an unaliased star keeps
        # its previous handling.
        if (
            isinstance(scope.expression, exp.Select)
            and _has_foreign_relation(scope.expression, passthrough_aliases)
            and _selects_star_outside_passthrough_cte(scope.expression, set(relations), passthrough_aliases)
        ):
            return None
        aliases = {alias: relation for alias, relation in relations.items() if alias != relation}
        if not aliases:
            continue
        # ``select alias.*`` (or a bare ``*``) outside a passthrough CTE forwards every
        # upstream column under a name the passes here do not follow, e.g. a dedup
        # subquery. The read set is unknowable, so bail as before aliases were resolved
        # and let callers fall back (validate: scope qualify; impact: manifest columns).
        if _selects_star_outside_passthrough_cte(scope.expression, set(aliases), passthrough_aliases):
            return None
        for col_node in scope.columns:
            relation = aliases.get(col_node.table.lower())
            if relation is not None and _is_upstream_column(col_node.name.lower(), relation):
                cols_read.add(col_node.name.lower())

    # Pass 2: unqualified column refs in SELECT/WHERE of passthrough-only sources.
    # Skipped when the immediate FROM is a subquery (not a direct table ref),
    # since a subquery-wrapped source may add computed columns (e.g. ROW_NUMBER())
    # that should not be attributed to the upstream.
    for select_node in parsed_sql.find_all(exp.Select):
        from_clause = select_node.args.get("from_")
        if from_clause is None:
            continue
        # Require a direct table reference (not a subquery) in the FROM clause.
        from_source = from_clause.this
        if not isinstance(from_source, exp.Table):
            continue
        # Match the relation's name, not its alias: ``from ref_x as r`` reads ref_x.
        if from_source.name.lower() not in passthrough_aliases:
            continue
        foreign_columns = _foreign_relation_columns(select_node, passthrough_aliases)
        if foreign_columns is None:
            continue  # Pass 1b bailed if a bare column here could be the ref's.
        clauses: list[exp.Expression] = list(select_node.expressions)
        where = select_node.args.get("where")
        if where is not None:
            clauses.append(where)
        for clause in clauses:
            for col_node in clause.find_all(exp.Column):
                if col_node.args.get("table") is not None:
                    continue
                # Prune columns that live inside a nested subquery of this clause
                # (e.g. `where x in (select y from other_ref where z = ...)`): their
                # nearest enclosing SELECT is the inner query, so they belong to a
                # different ref and must not be attributed to this passthrough source.
                if _nearest_enclosing_select(col_node) is not select_node:
                    continue
                col_name = col_node.name.lower()
                if col_name not in foreign_columns and _is_upstream_column(col_name, from_source.name.lower()):
                    cols_read.add(col_name)

    return cols_read if cols_read else None


def _qualified_against_upstreams(
    clean_sql: str, downstream_parsed: ParsedModel, upstream_columns: Mapping[str, set[str]]
) -> tuple[exp.Expr, dict[str, str]] | None:
    """Qualify *clean_sql* with each ref/source placeholder anchored to its known columns.

    Returns the qualified AST and a map of placeholder to upstream name, or
    ``None`` when no upstream schema is known or the SQL does not parse or
    qualify.
    """
    schema: dict[str, object] = {}
    placeholder_to_name: dict[str, str] = {}
    for placeholder, model_name in downstream_parsed.ref_placeholder_map.items():
        cols = upstream_columns.get(model_name)
        if cols:
            schema[placeholder] = {col.lower(): "VARCHAR" for col in cols}
            placeholder_to_name[placeholder] = model_name
    for placeholder, source_key in downstream_parsed.source_placeholder_map.items():
        cols = upstream_columns.get(source_key)
        if cols:
            schema[placeholder] = {col.lower(): "VARCHAR" for col in cols}
            placeholder_to_name[placeholder] = source_key
    if not schema:
        return None

    try:
        statements = sqlglot.parse(clean_sql, dialect="trino", error_level=sqlglot.ErrorLevel.IGNORE)
        ast = next((s for s in reversed(statements) if s is not None), None)
        if ast is None:
            return None
        qualified = qualify(
            ast,
            schema=schema,
            dialect="trino",
            validate_qualify_columns=False,
            allow_partial_qualification=True,
        )
    except Exception:  # noqa: BLE001 — any parse/optimizer failure means "can't attribute"
        return None
    return qualified, placeholder_to_name


def consumed_columns_by_ref_via_scope(
    downstream_parsed: ParsedModel,
    upstream_columns: dict[str, set[str]],
) -> dict[str, set[str]]:
    """Attribute consumed columns to *every* upstream ref/source in one qualify pass.

    A precise, join-aware complement to :func:`get_columns_read_from_ref`, which
    bails (returns ``None``) when a downstream reads a ref through a JOIN to another
    table or through a subquery ``FROM`` — the shapes where bare-column attribution
    is ambiguous without full alias resolution. sqlglot's ``qualify()`` (with
    ``allow_partial_qualification`` so a genuinely-broken column does not abort the
    pass) resolves every column reference to its source relation across the
    CTE/subquery/JOIN graph; :func:`traverse_scope` then attributes each column to
    the ``ref_``/``source_`` placeholder it ultimately reads from — including
    columns used only in ``WHERE``/``JOIN``/``GROUP BY`` and columns that don't
    exist upstream (so a broken reference through a JOIN is still catchable).

    *upstream_columns* maps a ref model name / ``source.table`` key to its known
    columns (same shape as :func:`expand_star_with_schema`). Only placeholders whose
    schema is known are anchored; a placeholder with no schema cannot be resolved to
    a base relation and is omitted from the result.

    Only columns whose resolved source is *exactly* a known placeholder's base table
    are collected: an ambiguous bare column that qualify() cannot pin to a ref is
    dropped rather than guessed. The result is therefore safe to diff against each
    upstream's schema — it may under-report, but never mis-attributes a foreign
    column to a ref (no false ``broken_ref_columns``).

    The whole model is parsed and qualified once, so callers needing several refs'
    consumed sets (the common JOIN-heavy case) pay a single qualify cost rather than
    one per ref. Returns ``{upstream_name: consumed_columns}`` for every ref/source
    that resolved to at least one column; empty when the SQL is unavailable, no
    upstream schema is known, or ``qualify()`` fails.
    """
    # Placeholder identifiers only appear in the raw (Jinja) SQL; compiled SQL uses
    # physical relation names with no reliable ref_/source_ prefix (see
    # get_columns_read_from_ref / resolve_star_columns for the same constraint).
    # Use the placeholder maps already on the model (they align with the tokens
    # strip_jinja emits into clean_sql) rather than re-deriving them, so a model
    # whose SQL is already placeholder-substituted still resolves.
    sql_path = downstream_parsed.source_path
    if sql_path is None or not sql_path.exists():
        return {}

    try:
        clean_sql = strip_jinja(sql_path.read_text(), downstream_parsed.macro_sources).clean_sql
    except Exception:  # noqa: BLE001
        return {}

    anchored = _qualified_against_upstreams(clean_sql, downstream_parsed, upstream_columns)
    if anchored is None:
        return {}
    qualified, placeholder_to_name = anchored

    consumed: dict[str, set[str]] = {}
    for scope in traverse_scope(qualified):
        for column in scope.columns:
            qualifier = column.table
            if not qualifier:
                continue
            source = scope.sources.get(qualifier)
            if not (isinstance(source, exp.Table) and source.name in placeholder_to_name):
                continue
            col_name = column.name.lower()
            if col_name and col_name != "*":
                consumed.setdefault(placeholder_to_name[source.name], set()).add(col_name)

    return consumed


def passthrough_columns_via_scope(
    downstream_parsed: ParsedModel,
    upstream_columns: dict[str, set[str]],
) -> dict[str, list[tuple[str, str]]]:
    """Map each output column that passes an upstream column through to the column it passes.

    Passed through means renamed or cast and nothing more, followed across CTEs
    and subqueries: ``page_ptr_id as wagtail_page_id`` or
    ``cast(rank as bigint) as course_rank`` is, ``lower(title)`` or
    ``coalesce(a, b)`` is not. A column of a ``UNION`` passes the column of every
    branch that passes one straight; the other set operations take only the
    left branch's rows, so only it counts.

    Unlike :func:`consumed_columns_by_ref_via_scope`, the project's macros are
    expanded in every model, not only in one that is nothing but macro calls:
    ``deduplicate_raw_table`` emits the CTE a model selects from, and without it
    no column of the model reaches its source.

    *upstream_columns* is keyed as for :func:`consumed_columns_by_ref_via_scope`.
    Returns ``{output_column: [(upstream_name, upstream_column), ...]}`` for the
    output columns that pass at least one through; empty when the SQL is
    unavailable or does not qualify.
    """
    sql_path = downstream_parsed.source_path
    if sql_path is None or not sql_path.exists():
        return {}
    sql = sql_path.read_text()
    try:
        clean_sql = _render_jinja(sql, downstream_parsed.macro_sources)[0]
    except Exception:  # noqa: BLE001 — a macro that needs a real dbt context: keep the placeholders
        clean_sql = strip_jinja(sql).clean_sql

    anchored = _qualified_against_upstreams(clean_sql, downstream_parsed, upstream_columns)
    if anchored is None:
        return {}
    qualified, placeholder_to_name = anchored
    root = build_scope(qualified)
    if root is None:
        return {}
    return {
        column: [(placeholder_to_name[table], name) for table, name in passed if table in placeholder_to_name]
        for column, passed in _scope_outputs(root, {})
        if any(table in placeholder_to_name for table, _ in passed)
    }


_ScopeOutputs = list[tuple[str, list[tuple[str, str]]]]


def _scope_outputs(scope: Scope, traced: dict[int, _ScopeOutputs]) -> _ScopeOutputs:
    """Return each output column of *scope* in order, with the ``(table, column)`` pairs it passes through.

    *traced* holds the scopes already traced, by id: every column of a CTE's
    reader asks for the CTE's outputs, so without it a chain of CTEs is traced
    once per column per level.
    """
    if id(scope) not in traced:
        traced[id(scope)] = _traced_outputs(scope, traced)
    return traced[id(scope)]


def _traced_outputs(scope: Scope, traced: dict[int, _ScopeOutputs]) -> _ScopeOutputs:
    if isinstance(scope.expression, exp.SetOperation):
        left, right = (_scope_outputs(branch, traced) for branch in scope.set_operation_scopes)
        if not isinstance(scope.expression, exp.Union):
            return left
        return [(name, passed + right[position][1]) for position, (name, passed) in enumerate(left[: len(right)])]
    # A table function (UNNEST) makes its columns rather than passing any.
    if not isinstance(scope.expression, exp.Query):
        return []
    return [
        (projection.alias_or_name.lower(), _passed(scope, projection, traced))
        for projection in scope.expression.selects
    ]


def _passed(scope: Scope, expression: exp.Expr, traced: dict[int, _ScopeOutputs]) -> list[tuple[str, str]]:
    # TryCast is a Cast.
    while isinstance(expression, exp.Alias | exp.Cast | exp.Paren):
        expression = expression.this
    if not isinstance(expression, exp.Column):
        return []
    source = scope.sources.get(expression.table)
    if isinstance(source, exp.Table):
        return [(source.name, expression.name.lower())]
    if isinstance(source, Scope):
        return dict(_scope_outputs(source, traced)).get(expression.name.lower(), [])
    return []


def consumed_columns_via_scope(
    downstream_parsed: ParsedModel,
    upstream_name: str,
    upstream_columns: dict[str, set[str]],
) -> set[str] | None:
    """Columns read from ``ref(upstream_name)``, resolved via sqlglot scopes.

    Single-ref convenience wrapper over :func:`consumed_columns_by_ref_via_scope`
    (which qualifies the whole model once and attributes every upstream). See that
    function for the resolution contract and safety guarantees. Returns the
    consumed-column set, or ``None`` when *upstream_name* is not a ref of the model,
    its schema is unknown, the SQL is unavailable, or ``qualify()`` fails.
    """
    if upstream_name not in downstream_parsed.refs:
        return None
    return consumed_columns_by_ref_via_scope(downstream_parsed, upstream_columns).get(upstream_name)
