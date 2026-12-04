"""Tests for the starrocks_reserved_words validate check."""

from __future__ import annotations

from pathlib import Path

import pytest

from ol_dbt_cli.lib.reserved_words import RESERVED_WORDS_CHECK, check_reserved_words
from tests.source_checks import error_messages

REPO_ROOT = Path(__file__).resolve().parents[3]


def _messages(dbt_dir: Path) -> list[str]:
    return error_messages(check_reserved_words, RESERVED_WORDS_CHECK, dbt_dir)


def _model(dbt_dir: Path, sql: str) -> list[str]:
    (dbt_dir / "models" / "m.sql").write_text(sql)
    return _messages(dbt_dir)


@pytest.mark.parametrize(
    ("sql", "message"),
    [
        ("select\n    t.key\nfrom t\n", "models/m.sql:2 uses the reserved word key after a qualifier"),
        ("select body as text from t", "models/m.sql:1 uses the reserved word text as an alias"),
        ("select text from t", "models/m.sql:1 uses the reserved word text as a column"),
        ("select a, key from t", "models/m.sql:1 uses the reserved word key as a column"),
        ("select a from t where key = 1", "models/m.sql:1 uses the reserved word key as a column"),
        ("select a from t group by key", "models/m.sql:1 uses the reserved word key as a column"),
        ("select a from t join u using (key)", "models/m.sql:1 uses the reserved word key as a column"),
        ("select files.a from {{ ref('x') }}", "models/m.sql:1 uses the reserved word files as a column"),
        ("select a from {{ ref('x') }} as files", "models/m.sql:1 uses the reserved word files as an alias"),
        ("select x.row_number from x", "models/m.sql:1 uses the reserved word row_number after a qualifier"),
        ("select {{ ref('x') }}.key", "models/m.sql:1 uses the reserved word key after a qualifier"),
        ("select a.KEY from a", "models/m.sql:1 uses the reserved word key after a qualifier"),
        (
            "with files as (select 1 as a)\nselect a from x",
            "models/m.sql:1 uses the reserved word files as a relation name",
        ),
        (
            "select a from t left join files as f on true",
            "models/m.sql:1 uses the reserved word files as a relation name",
        ),
        ("select a * key from t", "models/m.sql:1 uses the reserved word key as a column"),
        ("select a from t where b like key", "models/m.sql:1 uses the reserved word key as a column"),
        ("select a key from t", "models/m.sql:1 uses the reserved word key as an alias without as"),
        ("select coalesce(b, c) key, d from t", "models/m.sql:1 uses the reserved word key as an alias without as"),
        ("select a from t files where true", "models/m.sql:1 uses the reserved word files as an alias without as"),
        (
            "with c as (select 'body' as text)\nselect * from c",
            "models/m.sql:1 uses the reserved word text as an alias",
        ),
        ("select cast(a as varchar) as text from t", "models/m.sql:1 uses the reserved word text as an alias"),
    ],
)
def test_reports_a_reserved_word_used_as_an_identifier(dbt_dir: Path, sql: str, message: str) -> None:
    assert _model(dbt_dir, sql) == [message]


@pytest.mark.parametrize(
    "sql",
    [
        "select {{ adapter.quote('key') }}, t.{{ adapter.quote('text') }} from t",
        "select `key`, t.`text` from t",
        "select 'key' as k, 'a.text' as v from t",
        "select 1 -- t.key\n",
        "select 1 /* select text */",
        "select 1 {# t.key #}",
        "{{ config(materialized='table', unique_key='key') }}\nselect 1",
        "select {{ dbt.concat(['a', \"'key'\"]) }}",
        "{% set row = {'key': 1, 'text': 2} %}\nselect 1",
    ],
)
def test_ignores_quoted_names_comments_and_one_word_jinja_strings(dbt_dir: Path, sql: str) -> None:
    assert _model(dbt_dir, sql) == []


@pytest.mark.parametrize(
    "sql",
    [
        "select distinct a, case when not exists (select 1) then null else true end from t",
        "select a from t where a is not null and b not in (1) or c between 1 and 2 order by a desc, b asc",
        "select row_number() over (partition by a order by b rows between unbounded preceding and current row)",
        "select left(a, 1), right(a, 1), if(a, 1, 2), replace(a, 'x', 'y'), mod(a, 2) from t",
        "select cast(a as varchar), cast(b as decimal(38, 2)), cast(c as array<json>), try_cast(d as int) from t",
        "select current_timestamp, current_date from t left join u on true",
        "select a from t union all select b from u",
        "select a from t group by grouping sets ((a), (b))",
        "select lag(a) ignore nulls over (order by b), c collate utf8mb4_bin from t",
        '{% set pattern = "\'answer keys?|with (solutions|answers)" %}\nselect 1',
        "{{ config(post_hook='drop table if exists x force') }}\nselect 1",
        "select {{ adapter.quote('partner key') }} as partner_key from t",
        "select {{ adapter.quote('key metrics') }} as key_metrics from t",
        "{{ config(post_hook='select 1; drop table if exists x force') }}\nselect 1",
        "{% macro m() %}create table t (id int, primary key (id)) as select 1{% endmacro %}",
        "{{ config(post_hook='grant select on table {{ this }} to role r') }}\nselect 1",
        "select {{ dbt_utils.generate_surrogate_key(['cast(' ~ a ~ '.user_id as varchar)', b]) }}",
        "select {{ f(\"x\" ~ ' as json), ' ~ p) }}",
    ],
)
def test_ignores_keywords_used_as_keywords(dbt_dir: Path, sql: str) -> None:
    assert _model(dbt_dir, sql) == []


@pytest.mark.parametrize(
    "sql",
    [
        """{{ config(post_hook="update {{ this }} set t.key = 1") }}\nselect 1""",
        """{% set where = "where key = 1" %}\nselect 1""",
        """{% set q = "select a from t, e.g. key" %}\nselect 1""",
    ],
)
def test_reports_sql_passed_as_a_jinja_string(dbt_dir: Path, sql: str) -> None:
    assert len(_model(dbt_dir, sql)) == 1


@pytest.mark.parametrize(
    "sql",
    [
        """{{ exceptions.raise_compiler_error("the key column is missing") }}""",
        """{{ log("Database path: " ~ target.path, info=True) }}""",
        """{% set message = "Run with --full-refresh, or give it a +schema so its layer can be resolved." %}""",
    ],
)
def test_ignores_jinja_messages(dbt_dir: Path, sql: str) -> None:
    assert _model(dbt_dir, sql) == []


def test_reports_tests_snapshots_and_macros_that_starrocks_renders(dbt_dir: Path) -> None:
    (dbt_dir / "tests").mkdir()
    (dbt_dir / "tests" / "t.sql").write_text("select t.key from t")
    (dbt_dir / "snapshots").mkdir()
    (dbt_dir / "snapshots" / "s.sql").write_text("select text from t")
    (dbt_dir / "macros" / "x.sql").write_text(
        "{% macro trino__f() %}select t.key{% endmacro %}\n"
        "{% macro default__g() %}select t.key{% endmacro %}\n"
        "{% macro starrocks__g() %}select t.{{ adapter.quote('key') }}{% endmacro %}\n"
        "{% macro h() %}select t.key{% endmacro %}\n"
    )
    assert _messages(dbt_dir) == [
        "macros/x.sql:4 uses the reserved word key after a qualifier",
        "snapshots/s.sql:1 uses the reserved word text as a column",
        "tests/t.sql:1 uses the reserved word key after a qualifier",
    ]


def test_reports_sql_expressions_in_yaml(dbt_dir: Path) -> None:
    (dbt_dir / "models" / "_models.yml").write_text(
        """
version: 2
models:
- name: m
  config:
    materialized: table
  data_tests:
  - dbt_utils.expression_is_true:
      arguments:
        expression: "key is not null"
  columns:
  - name: key
    description: the key of the row
"""
    )
    assert _messages(dbt_dir) == [
        "models/_models.yml uses the reserved word key as a column in "
        "models[0].data_tests[0].dbt_utils.expression_is_true.arguments.expression: key is not null"
    ]


def test_reports_a_tested_reserved_column_that_is_not_quoted(dbt_dir: Path) -> None:
    (dbt_dir / "models" / "_models.yml").write_text(
        """
version: 2
models:
- name: m
  columns:
  - name: text
    data_tests: [not_null]
  - name: key
    quote: true
    data_tests: [not_null]
  - name: keys
  - name: user_id
    data_tests: [not_null]
sources:
- name: s
  tables:
  - name: t
    columns:
    - name: Key
      tests: [unique]
"""
    )
    assert _messages(dbt_dir) == [
        "models/_models.yml column text is a reserved word and has data tests but does not set quote: true",
        "models/_models.yml column Key is a reserved word and has data tests but does not set quote: true",
    ]


def test_the_project_is_clean() -> None:
    assert _messages(REPO_ROOT / "src" / "ol_dbt") == []
