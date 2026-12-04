"""Refuse a StarRocks reserved word used as a bare identifier in the dbt project's SQL.

StarRocks lexes words such as ``key`` and ``text`` as keywords, and its grammar
accepts a keyword as an identifier only when it is in the ``nonReserved`` rule.
So ``t.key``, ``select text`` and ``x as key`` fail with ``1064 Unexpected
input``, while Trino and DuckDB, which PR CI compiles and unit tests on, accept
them. Such a name is quoted with ``{{ adapter.quote('key') }}``, and a YAML
column of that name that has data tests sets ``quote: true``, because generic
tests render the column name bare.

SQL gives no way to tell a keyword from an identifier by spelling, so the check
reports a reserved word only where it can only be an identifier:

- after a qualifier, ``t.key``;
- after ``as``, ``x as text``, unless inside ``cast(...)``, where it is a type;
- where an expression or a relation name starts (after ``select``, a comma,
  ``(``, ``by``, ``where``, ``and``, ``=``, ``with``, ``from``, ``join`` and the
  like) and not followed by ``(``, for the reserved words that do not themselves
  start or join an expression the way ``case``, ``null`` or ``from`` do;
- right after a term in a query and before a comma, the end or the next
  clause, as an alias written without ``as``: ``select a key from t``.

What is scanned and what is exempt is as for ``ol_dbt_cli.lib.operators``. A
string inside Jinja is read as SQL of its own when it holds whitespace, since a
single word there is a name or a config value (``adapter.quote('key')``,
``materialized='table'``). A column passed to a macro as a one-word string,
e.g. ``generate_surrogate_key(['key'])``, is therefore not caught.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

from ol_dbt_cli.lib.sql_source import other_engine_spans, sql_terms, starrocks_macro_names, yaml_sql_strings
from ol_dbt_cli.lib.validation import Severity, ValidationReport
from ol_dbt_cli.lib.yaml_load import load_yaml

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

RESERVED_WORDS_CHECK = "starrocks_reserved_words"

# The keyword tokens of StarRocksLex.g4 that the nonReserved rule of StarRocks.g4
# leaves out, at StarRocks 4.1.8 (fe/fe-grammar/src/main/antlr/com/starrocks/grammar),
# the version the lakehouse clusters run.
STARROCKS_RESERVED_WORDS = frozenset(
    """
    add all alter analyze and array as asc asof between bigint bitmap bitshiftleft
    bitshiftright bitshiftrightlogical both by case char character check collate column
    compaction convert create cross cube current_date current_group current_role
    current_time current_timestamp current_user current_warehouse database databases
    decimal decimal128 decimal256 decimal32 decimal64 decimalv2 default deferred delete
    dense_rank desc describe distinct div double drop dual else exists explain false
    files first_value float for force from full function gin grant group grouping
    grouping_id groups having hll if ignore immediate in index infile inner insert int
    integer intersect into invoker is join json key keys kill lag largeint last_value
    lateral lead left like limit load localtime localtimestamp maxvalue microsecond
    millisecond mod not ntile null on optimize or order outer outfile over partition
    percentile prepare primary procedure range read regexp release rename replace revoke
    right rlike row_number rows schema schemas select set set_var show smallint table
    terminated text then tinyint to true union unique unsigned update use using values
    varchar when where with
    """.split()
)

# Reserved words that start, continue or join an expression or a clause as
# keywords: `select distinct`, `where not exists`, `, case when`, `(partition by`,
# a statement in a hook, a type in DDL or `array<varchar>`, a constraint in DDL.
_KEYWORDS_IN_EXPRESSIONS = frozenset(
    """
    add all alter analyze and array as asc between both by case create cross
    current_date current_group current_role current_time current_timestamp current_user
    current_warehouse delete desc describe distinct div drop else exists explain false
    for from full grant group grouping groups having if in inner insert intersect into is join
    kill lateral left like limit load localtime localtimestamp mod not null on optimize
    or order outer over partition prepare range regexp release rename replace revoke
    right rlike rows select set show table then to true union update use using values
    when where with
    bigint bitmap char character decimal decimal128 decimal256 decimal32 decimal64
    decimalv2 double float hll int integer largeint percentile smallint tinyint unsigned
    varchar
    check default primary unique
    """.split()
)

# Tokens after which an expression or a relation name starts.
_EXPRESSION_STARTS = frozenset(
    {"select", "distinct", ",", "(", "by", "where", "and", "or", "on", "when", "then", "else", "not", "having"}
    | {"between", "case", "like", "=", "<", ">", "+", "-", "*", "/", "%"}
    | {"with", "from", "join"}
)
_RELATION_STARTS = frozenset({"with", "from", "join"})
# Reserved words that follow a term as keywords rather than as an alias without
# `as`: `lag(x) ignore nulls`, `a collate utf8mb4_bin`, `t asof join u`,
# `interval 1 millisecond`.
_KEYWORDS_AFTER_TERMS = frozenset({"ignore", "collate", "asof", "microsecond", "millisecond"})
# What follows an alias: the next select item, the end of the list or the
# relation, or the next clause.
_AFTER_ALIAS = frozenset(
    {",", ")", ";", "from", "where", "join", "left", "right", "inner", "full", "cross", "on", "using", "group"}
    | {"order", "having", "limit", "union", "intersect", "except", "window", "qualify", "lateral"}
)
_CAST_FUNCTIONS = frozenset({"cast", "try_cast"})
# Reserved words that name a type, after `as` in a cast or inside `array<...>`.
_TYPE_WORDS = frozenset(
    """
    array bigint bitmap char character decimal decimal128 decimal256 decimal32 decimal64
    decimalv2 double float hll int integer json largeint percentile smallint text tinyint
    unsigned varchar
    """.split()
)
# A statement after `as`, as in `create table t as select`.
_QUERY_STARTS = frozenset({"select", "with", "values"})

_TOKENS = re.compile(r"\w+|[^\w\s]")
_BACKTICKED = re.compile(r"`[^`\n]*`")
_WHITESPACE = re.compile(r"\s")

_SQL_DIRS = ("models", "macros", "tests", "snapshots", "analyses")
_YAML_DIRS = (*_SQL_DIRS, "seeds")
_TEST_KEYS = ("data_tests", "tests")

_DETAIL = (
    "StarRocks lexes it as a keyword and fails the build with 1064 Unexpected input; Trino and DuckDB accept it. "
    "Quote it with {{ adapter.quote('<name>') }}, which renders `<name>` on StarRocks and \"<name>\" elsewhere."
)
_COLUMN_DETAIL = (
    "Generic tests render the column name bare, so StarRocks fails the test with 1064 Unexpected input. "
    "Set quote: true on the column."
)


def _reserved_uses(text: str, *, fragment: bool) -> Iterator[tuple[int, str, str]]:
    """Yield ``(offset, word, how)`` for each reserved word *text* uses as an identifier.

    :param text: SQL with its comments blanked and its literals and values filled, as from ``sql_terms``.
    :param fragment: Whether *text* is a string from inside Jinja, which may hold
        part of a cast built by concatenation (``' as varchar)'``).
    :returns: The offset of the word, the word, and how it is used.
    :rtype: Iterator[tuple[int, str, str]]
    """
    text = _BACKTICKED.sub(lambda m: "_" * len(m.group()), text)
    tokens = [(match.start(), match.group().lower()) for match in _TOKENS.finditer(text)]
    # The token before each open parenthesis, to tell a cast's type from an alias.
    parens: list[str] = []
    in_query = False
    for index, (offset, term) in enumerate(tokens):
        in_query = (in_query or term == "select") and term != ";"
        previous = tokens[index - 1][1] if index else None
        following = tokens[index + 1][1] if index + 1 < len(tokens) else None
        if term == "(":
            parens.append(previous or "")
        elif term == ")":
            if parens:
                parens.pop()
        elif term not in STARROCKS_RESERVED_WORDS:
            continue
        elif previous == ".":
            yield offset, term, "after a qualifier"
        elif previous == "as":
            in_cast = parens and parens[-1] in _CAST_FUNCTIONS
            # A cast built from Jinja strings reaches here without its `cast(`: "' as varchar)'".
            split_cast = fragment and term in _TYPE_WORDS and following in {"(", ")", "<"}
            if not (in_cast or split_cast or term in _QUERY_STARTS):
                yield offset, term, "as an alias"
        elif (
            following != "("
            and term not in _KEYWORDS_IN_EXPRESSIONS
            and (previous is None or previous in _EXPRESSION_STARTS)
            and not (previous == "<" and term in _TYPE_WORDS)
        ):
            yield offset, term, "as a relation name" if previous in _RELATION_STARTS else "as a column"
        elif (
            in_query
            and (following is None or following in _AFTER_ALIAS)
            and previous is not None
            and (previous == ")" or (previous[0].isalnum() or previous[0] == "_"))
            and previous not in STARROCKS_RESERVED_WORDS
            and term not in _KEYWORDS_IN_EXPRESSIONS
            and term not in _KEYWORDS_AFTER_TERMS
            and term not in _TYPE_WORDS
        ):
            yield offset, term, "as an alias without as"


def _sql_uses(source: str, *, fragment: bool = False) -> Iterator[tuple[int, str, str]]:
    """Yield ``(offset, word, how)`` for each reserved identifier in *source* and the SQL strings its Jinja holds.

    :param source: The text of a SQL file, or a SQL string from YAML.
    :returns: The offset in *source* of the word, the word, and how it is used.
    :rtype: Iterator[tuple[int, str, str]]
    """
    text, fragments = sql_terms(source)
    yield from _reserved_uses(text, fragment=fragment)
    for start, string in fragments:
        for offset, word, how in _sql_uses(string, fragment=True):
            yield start + offset, word, how


def _columns(node: Any) -> Iterator[dict[str, Any]]:
    """Yield every column entry (a mapping under a ``columns`` list) in a parsed YAML document.

    :param node: A parsed YAML document, or a node of one.
    :returns: Each column mapping.
    :rtype: Iterator[dict[str, Any]]
    """
    if isinstance(node, list):
        for item in node:
            yield from _columns(item)
    elif isinstance(node, dict):
        for key, value in node.items():
            if key == "columns" and isinstance(value, list):
                yield from (column for column in value if isinstance(column, dict) and "name" in column)
            else:
                yield from _columns(value)


def check_reserved_words(dbt_dir: Path, report: ValidationReport) -> None:
    """Report every reserved word the project's SQL and YAML hand StarRocks as a bare identifier.

    :param dbt_dir: The dbt project directory.
    :param report: The report to add an ERROR to for each occurrence.
    """
    sql_files = sorted(path for name in _SQL_DIRS for path in (dbt_dir / name).rglob("*.sql"))
    yaml_files = [
        dbt_dir / "dbt_project.yml",
        *sorted(path for name in _YAML_DIRS for glob in ("*.yml", "*.yaml") for path in (dbt_dir / name).rglob(glob)),
    ]
    sources = {path: path.read_text() for path in sql_files}
    starrocks_macros = starrocks_macro_names(sources.values())

    for path, source in sources.items():
        exempt = other_engine_spans(source, starrocks_macros)
        for offset, word, how in _sql_uses(source):
            if any(start <= offset < end for start, end in exempt):
                continue
            line = source.count("\n", 0, offset) + 1
            report.add(
                RESERVED_WORDS_CHECK,
                Severity.ERROR,
                path.stem,
                f"{path.relative_to(dbt_dir).as_posix()}:{line} uses the reserved word {word} {how}",
                _DETAIL.replace("<name>", word),
            )

    for path in yaml_files:
        document = load_yaml(path.read_text())
        relative = path.relative_to(dbt_dir).as_posix()
        for key_path, value in yaml_sql_strings(document):
            if not _WHITESPACE.search(value.strip()):
                continue
            for _, word, how in _sql_uses(value):
                report.add(
                    RESERVED_WORDS_CHECK,
                    Severity.ERROR,
                    path.stem,
                    f"{relative} uses the reserved word {word} {how} in {key_path}: {value.strip()}",
                    _DETAIL.replace("<name>", word),
                )
        for column in _columns(document):
            name = str(column["name"])
            if (
                name.lower() in STARROCKS_RESERVED_WORDS
                and any(column.get(key) for key in _TEST_KEYS)
                and column.get("quote") is not True
            ):
                report.add(
                    RESERVED_WORDS_CHECK,
                    Severity.ERROR,
                    path.stem,
                    f"{relative} column {name} is a reserved word and has data tests but does not set quote: true",
                    _COLUMN_DETAIL,
                )
