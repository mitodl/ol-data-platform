"""Every DELETE in the dbt project keeps its plain conditions inside a subquery.

StarRocks 4.1.9 ignores a subquery that sits beside a plain condition in an
Iceberg DELETE: ``where a = 1 and exists (...)`` drops each data file whose rows
all have a = 1 (https://github.com/StarRocks/starrocks/pull/84275). Every
top-level condition therefore has to be an EXISTS or IN subquery. Drop this test
when no cluster runs a 4.1 release without that fix.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

DBT_DIR = Path(__file__).resolve().parents[2] / "ol_dbt"
SUBQUERY_CONDITION = re.compile(r"(exists|[\w.]+\s+(not\s+)?in)\s*\(\s*select\b.*\)", re.IGNORECASE | re.DOTALL)
COMMENT = re.compile(r"\{#.*?#\}|/\*.*?\*/|--[^\n]*", re.DOTALL)
JINJA_TAG = re.compile(r"\{%.*?%\}", re.DOTALL)
# Innermost first: a model's {{ config(...) }} holds a hook with expressions of its own.
JINJA_EXPRESSION = re.compile(r"\{\{(?:(?!\{\{).)*?\}\}", re.DOTALL)
ANY_DELETE = re.compile(r"\bdelete\s+from\b", re.IGNORECASE)
DELETE = re.compile(r"\bdelete\s+from\s+jinja\s+where\b", re.IGNORECASE)


def _top_level_conditions(sql: str) -> list[str]:
    """Split the text after a WHERE on its top-level ANDs, up to the end of the statement."""
    conditions, depth, start = [], 0, 0
    # String literals are matched to skip the parentheses and ANDs inside them.
    for token in re.finditer(r"'[^']*'|[()\"]|\band\b", sql, re.IGNORECASE):
        if token.group().startswith("'"):
            continue
        if token.group() == "(":
            depth += 1
        elif token.group() == ")":
            depth -= 1
        elif depth == 0:
            conditions.append(sql[start : token.start()])
            start = token.end()
            if token.group() == '"':
                return conditions
    return [*conditions, sql[start:]]


def _delete_conditions(source: str) -> list[str]:
    """Return the top-level conditions of every DELETE in a model or macro.

    :raises ValueError: when a DELETE isn't ``delete from {{ relation }} where``,
        so that its conditions can't be checked.
    """
    conditions = []
    source = COMMENT.sub(" ", source)
    parsed = 0
    for block in re.split(r"\{%-?\s*(?:endmacro|endcall|endset)\s*-?%\}", source):
        sql = JINJA_EXPRESSION.sub("jinja", JINJA_TAG.sub("", block))
        for delete in DELETE.finditer(sql):
            parsed += 1
            conditions += [condition.strip() for condition in _top_level_conditions(sql[delete.end() :])]
    if parsed != len(ANY_DELETE.findall(source)):
        msg = "write every DELETE as delete from {{ relation }} where ..., so its conditions can be checked"
        raise ValueError(msg)
    return conditions


def _unsafe_conditions(source: str) -> list[str]:
    return [condition for condition in _delete_conditions(source) if not SUBQUERY_CONDITION.fullmatch(condition)]


def _sources_with_deletes() -> list[Path]:
    return [
        path
        for folder in ("macros", "models", "snapshots")
        for path in sorted((DBT_DIR / folder).rglob("*.sql"))
        if ANY_DELETE.search(COMMENT.sub(" ", path.read_text()))
    ]


def test_finds_the_projects_deletes() -> None:
    assert {path.name for path in _sources_with_deletes()} >= {
        "starrocks_snapshot.sql",
        "starrocks_incremental_delete_insert.sql",
        "incremental_insert_then_delete.sql",
        "tfact_enrollment_external_ids.sql",
        "tfact_order.sql",
        "tfact_feedback.sql",
    }


@pytest.mark.parametrize("path", _sources_with_deletes(), ids=lambda path: path.name)
def test_every_delete_condition_is_a_subquery(path: Path) -> None:
    assert _unsafe_conditions(path.read_text()) == []


@pytest.mark.parametrize(
    ("sql", "unsafe"),
    [
        ("delete from {{ t }} where a is null and exists (select 1 from s)", ["a is null"]),
        ("delete from {{ t }} where exists (select 1 from s) and ({{ predicate }})", ["(jinja)"]),
        (
            "{{ config(post_hook=\"delete from {{ this }} where a = 1 and b in (select b from {{ ref('s') }})\") }}",
            ["a = 1"],
        ),
        ("delete from {{ t }} -- why\nwhere a = 1 and exists (select 1 from s)", ["a = 1"]),
        (
            "delete from {{ t }} where exists (select 1 from s where b = '(') and c in ('x')",
            ["c in ('x')"],
        ),
        ("delete/**/from {{ t }} where a = 1 and exists (select 1 from s)", ["a = 1"]),
        ("delete from {{ t }} where exists (select 1 from s where b = ') and (')", []),
        ("delete from {{ t }} where exists (select 1 from s where a and b)", []),
        ("delete from {{ t }} where a not in (select a from s) and b in (select b from s)", []),
    ],
)
def test_flags_a_plain_condition_beside_a_subquery(sql: str, unsafe: list[str]) -> None:
    assert _unsafe_conditions(sql) == unsafe


@pytest.mark.parametrize(
    "delete",
    [
        "delete from {{ t.schema }}.{{ t.identifier }} where a = 1 and exists (select 1 from s)",
        "delete from {{ t }}__x where a = 1 and exists (select 1 from s)",
        "delete from tfact where a = 1 and exists (select 1 from s)",
        "{{ 'delete from ' ~ t ~ ' where a = 1 and exists (select 1 from s)' }}",
    ],
)
def test_refuses_a_delete_it_cannot_parse_beside_one_it_can(delete: str) -> None:
    safe = "{% macro safe() %}delete from {{ t }} where a in (select a from s){% endmacro %}"
    with pytest.raises(ValueError, match="delete from"):
        _unsafe_conditions(f"{safe}\n{{% macro other() %}}{delete}{{% endmacro %}}")
