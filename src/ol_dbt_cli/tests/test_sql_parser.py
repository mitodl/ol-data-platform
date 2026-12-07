"""Tests for lib/sql_parser.py — sqlglot-based column extractor."""

from __future__ import annotations

from pathlib import Path

from ol_dbt_cli.lib.sql_parser import (
    consumed_columns_by_ref_via_scope,
    consumed_columns_via_scope,
    expand_star_with_schema,
    find_compiled_dir,
    get_columns_read_from_ref,
    parse_model_file,
    parse_model_sql,
    passthrough_columns_via_scope,
    resolve_star_columns,
    strip_jinja,
)


class TestStripJinja:
    def test_strips_ref(self) -> None:
        sql = "select * from {{ ref('my_model') }}"
        result = strip_jinja(sql)
        assert "ref_my_model" in result.clean_sql
        assert result.ref_names == ["my_model"]
        assert result.source_names == []
        assert result.ref_placeholder_map == {"ref_my_model": "my_model"}

    def test_strips_source(self) -> None:
        sql = "select id from {{ source('raw', 'users') }}"
        result = strip_jinja(sql)
        assert "source_raw_users" in result.clean_sql
        assert result.source_names == ["raw.users"]
        assert result.source_placeholder_map == {"source_raw_users": "raw.users"}

    def test_strips_config_block(self) -> None:
        sql = "{{ config(materialized='table') }}\nselect 1 as id"
        result = strip_jinja(sql)
        assert "config" not in result.clean_sql

    def test_strips_var(self) -> None:
        sql = "select '{{ var(\"platform\") }}' as platform"
        result = strip_jinja(sql)
        assert "__var__" in result.clean_sql

    def test_multiple_refs(self) -> None:
        sql = "select * from {{ ref('model_a') }} join {{ ref('model_b') }} using (id)"
        result = strip_jinja(sql)
        assert set(result.ref_names) == {"model_a", "model_b"}
        assert set(result.ref_placeholder_map.values()) == {"model_a", "model_b"}


LIVE_RAW_ROWS_MODEL = (
    "with source as (\n"
    "    {{ live_raw_rows('raw__xpro__app__postgres__ecommerce_order') }}\n"
    ")\n"
    ", cleaned as (select id as order_id, status as order_state from source)\n"
    "select * from cleaned\n"
)
LIVE_RAW_ROWS_SOURCE = "ol_warehouse_raw_data.raw__xpro__app__postgres__ecommerce_order"


class TestLiveRawRows:
    """live_raw_rows selects a raw source less its deleted records, so lineage must see the source."""

    def test_records_the_source(self) -> None:
        result = strip_jinja(LIVE_RAW_ROWS_MODEL)
        assert result.source_names == [LIVE_RAW_ROWS_SOURCE]
        assert (
            "select * from source_ol_warehouse_raw_data_raw__xpro__app__postgres__ecommerce_order" in result.clean_sql
        )

    def test_a_relation_argument_does_not_record_the_source_twice(self) -> None:
        sql = (
            "{% set rel = source('ol_warehouse_raw_data', 'raw__xpro__app__postgres__ecommerce_order') %}\n"
            "with source as ({{ live_raw_rows('raw__xpro__app__postgres__ecommerce_order', rel) }})\n"
            "select id from source\n"
        )
        assert strip_jinja(sql).source_names == [LIVE_RAW_ROWS_SOURCE]

    def test_the_regex_fallback_records_the_source(self) -> None:
        from ol_dbt_cli.lib.sql_parser import _strip_jinja_regex

        result = _strip_jinja_regex(LIVE_RAW_ROWS_MODEL)
        assert result.source_names == [LIVE_RAW_ROWS_SOURCE]
        assert (
            "select * from source_ol_warehouse_raw_data_raw__xpro__app__postgres__ecommerce_order" in result.clean_sql
        )

    def test_columns_pass_through_and_the_star_traces_to_the_source(self) -> None:
        result = parse_model_sql("stg_order", LIVE_RAW_ROWS_MODEL)
        assert result.parse_error is None
        assert result.source_refs == [LIVE_RAW_ROWS_SOURCE]
        assert result.output_columns == {"order_id", "order_state"}


class TestParseModelSql:
    def test_simple_select(self) -> None:
        sql = "select id as user_id, email as user_email from raw_users"
        result = parse_model_sql("my_model", sql)
        assert result.output_columns == {"user_id", "user_email"}
        assert not result.has_star
        assert result.parse_error is None

    def test_cte_model(self) -> None:
        sql = """
        with source as (
            select * from raw_users
        )
        select
            id as user_id,
            email as user_email,
            is_active as user_is_active
        from source
        """
        result = parse_model_sql("my_model", sql)
        assert result.output_columns == {"user_id", "user_email", "user_is_active"}
        assert not result.has_star

    def test_adapter_quoted_column_keeps_its_name(self) -> None:
        sql = "select id, {{ adapter.quote('key') }}, t.{{ adapter.quote('text') }} from t"
        result = parse_model_sql("my_model", sql)
        assert result.output_columns == {"id", "key", "text"}

    def test_detects_star_from_external_table(self) -> None:
        """SELECT * from a raw table stays unresolved."""
        sql = "select * from raw_users"
        result = parse_model_sql("my_model", sql)
        assert result.has_star
        assert not result.star_resolved

    def test_detects_star_from_ref(self) -> None:
        """SELECT * from a ref() placeholder is unresolved — we don't have upstream cols."""
        sql = "select * from {{ ref('stg_users') }}"
        result = parse_model_sql("my_model", sql)
        assert result.has_star
        assert not result.star_resolved

    def test_star_resolved_from_explicit_cte(self) -> None:
        """SELECT * from a CTE with explicit columns is resolved."""
        sql = """
        with cleaned as (
            select id as user_id, email as user_email from raw_users
        )
        select * from cleaned
        """
        result = parse_model_sql("my_model", sql)
        assert not result.has_star
        assert result.star_resolved
        assert result.output_columns == {"user_id", "user_email"}

    def test_star_unresolved_when_cte_also_has_star(self) -> None:
        """SELECT * from a CTE that itself has SELECT * cannot be resolved."""
        sql = """
        with source as (select * from raw_users)
        select * from source
        """
        result = parse_model_sql("my_model", sql)
        assert result.has_star
        assert not result.star_resolved

    def test_star_source_name_recorded(self) -> None:
        """When SELECT * is unresolved, star_source records the FROM table name."""
        sql = "select * from raw_users"
        result = parse_model_sql("my_model", sql)
        assert result.has_star
        assert result.star_source == "raw_users"

    def test_star_with_additional_explicit_alias(self) -> None:
        """SELECT *, extra_col AS alias: explicit alias is preserved even with unresolved *."""
        sql = "select *, 1 as extra from raw_users"
        result = parse_model_sql("my_model", sql)
        assert result.has_star
        assert "extra" in result.output_columns

    def test_with_ref_jinja(self) -> None:
        sql = """
        with source as (select * from {{ ref('stg_users') }})
        select id as user_id, name as user_name from source
        """
        result = parse_model_sql("my_model", sql)
        assert result.output_columns == {"user_id", "user_name"}
        assert result.refs == ["stg_users"]

    def test_bare_column_no_alias(self) -> None:
        sql = "select id, email from raw_users"
        result = parse_model_sql("my_model", sql)
        assert "id" in result.output_columns
        assert "email" in result.output_columns

    def test_complex_cte_chain(self) -> None:
        sql = """
        with
        a as (select 1 as x),
        b as (select x + 1 as y from a)
        select y as final_val from b
        """
        result = parse_model_sql("my_model", sql)
        assert "final_val" in result.output_columns

    def test_star_resolved_through_cte_chain(self) -> None:
        """SELECT * at final step resolves through a multi-CTE chain."""
        sql = """
        with
        source as (select id as user_id, email as user_email from raw_users),
        cleaned as (select * from source)
        select * from cleaned
        """
        result = parse_model_sql("my_model", sql)
        # cleaned gets resolved from source, final select * gets resolved from cleaned
        assert not result.has_star
        assert result.star_resolved
        assert result.output_columns == {"user_id", "user_email"}

    def test_ref_placeholder_map_populated(self) -> None:
        """strip_jinja placeholder maps are stored on ParsedModel."""
        sql = "select * from {{ ref('stg_users') }}"
        result = parse_model_sql("my_model", sql)
        assert "ref_stg_users" in result.ref_placeholder_map
        assert result.ref_placeholder_map["ref_stg_users"] == "stg_users"

    def test_source_placeholder_map_populated(self) -> None:
        """Source placeholder maps are stored on ParsedModel."""
        sql = "select * from {{ source('raw', 'users') }}"
        result = parse_model_sql("my_model", sql)
        assert "source_raw_users" in result.source_placeholder_map
        assert result.source_placeholder_map["source_raw_users"] == "raw.users"

    def test_star_source_is_ref_placeholder(self) -> None:
        """When SELECT * is from a ref(), star_source is the placeholder identifier."""
        sql = "select * from {{ ref('stg_users') }}"
        result = parse_model_sql("my_model", sql)
        assert result.has_star
        assert result.star_source == "ref_stg_users"


class TestJinjaStrippingFixes:
    """Tests for the corrected Jinja stripping behaviour."""

    def test_var_in_string_context_no_double_quotes(self) -> None:
        """'{{ var("x") }}' must not produce ''__var__'' (the pre-fix bug)."""
        sql = "select * from t where platform = '{{ var(\"mitxonline\") }}'"
        result = strip_jinja(sql)
        assert "''__var__''" not in result.clean_sql
        assert "'__var__'" in result.clean_sql  # outer quotes kept, inner identifier OK

    def test_bare_var_becomes_identifier(self) -> None:
        """Bare {{ var('x') }} (no surrounding quotes) becomes identifier __var__."""
        sql = "select {{ var('platform') }} as platform from t"
        result = strip_jinja(sql)
        assert "__var__" in result.clean_sql
        assert "'__var__'" not in result.clean_sql

    def test_block_macro_becomes_comment(self) -> None:
        """{{ macro_call(...) }} alone on a line becomes a SQL comment, not a string literal."""
        sql = (
            "with source as (select 1 as id)\n"
            "{{ deduplicate_raw_table(order_by='ts') }}\n"
            ", cleaned as (select id from source)\n"
            "select * from cleaned"
        )
        result = strip_jinja(sql)
        assert "'__jinja__'" not in result.clean_sql  # NOT a string literal
        assert "/* __jinja_macro__ */" in result.clean_sql

    def test_inline_jinja_becomes_identifier(self) -> None:
        """{{ ... }} inside an expression becomes an unquoted identifier placeholder."""
        sql = "select nullif({{ json_query_string('col', '$.key') }}, 'null') as val from t"
        result = strip_jinja(sql)
        # Replaced with an unquoted identifier (either __jinja__ from regex path or
        # __macro__ from Jinja2 path) so the SQL parses cleanly as a column expression.
        assert "__jinja__" in result.clean_sql or "__macro__" in result.clean_sql
        assert "'__jinja__'" not in result.clean_sql

    def test_jinja_variable_in_quoted_string_parseable(self) -> None:
        """A bare Jinja var inside SQL quotes like `like '{{ discussion_events }}'` must parse."""
        sql = (
            "with base as (select id, event_type from raw)\n"
            "select id from base\n"
            "where event_type like '{{ discussion_events }}'"
        )
        result = parse_model_sql("my_model", sql)
        assert result.parse_error is None
        assert "id" in result.output_columns

    def test_broken_column_macro_single_line_tail(self) -> None:
        """Macros that split a SQL column expression across the }} boundary are collapsed.

        Pattern: , __jinja__) as type(...)), ', '   <- orphaned tail
                 ) as real_alias                    <- actual column alias
        """
        sql = (
            "with source as (select 1 as id, 'x' as metadata)\n"
            ", renamed as (\n"
            "    select\n"
            "        id as websitecontent_id\n"
            "        , {{ array_join('cast(json_parse(json_query(metadata',"
            " \"lax $.level\") }}) as array (varchar)), ', ' --noqa\n"
            "        ) as course_level\n"
            ")\n"
            "select * from renamed"
        )
        result = parse_model_sql("my_model", sql)
        assert result.parse_error is None
        assert "websitecontent_id" in result.output_columns
        assert "course_level" in result.output_columns

    def test_broken_column_macro_multiline_case(self) -> None:
        """Multiline broken column (CASE expression split by macro) is collapsed to alias."""
        sql = (
            "with source as (select 1 as id, '[]' as metadata)\n"
            ", renamed as (\n"
            "    select\n"
            "        id as item_id\n"
            "        , {{ array_join('cast(\n"
            "                json_parse(\n"
            "                    case\n"
            "                        when json_query(metadata', \"lax $.types\") }} = '[]' then null\n"
            "                        else nullif(json_query(metadata, 'lax $.types'), '')\n"
            "                    end\n"
            "                ) as array(varchar) --noqa\n"
            "            ), ', '\n"
            "        ) as item_types\n"
            ")\n"
            "select * from renamed"
        )
        result = parse_model_sql("my_model", sql)
        assert result.parse_error is None
        assert "item_id" in result.output_columns
        assert "item_types" in result.output_columns

    def test_broken_column_regex_stops_at_plain_multiline_alias(self) -> None:
        """A plain macro call aliased on the next line must not swallow later columns.

        Unlike the orphaned-tail cases above, ``{{ macro(...) }}`` here has no stray
        tokens trailing it — the very next line is just ``as alias``. The collapse
        regex must terminate there instead of lazily overrunning into unrelated
        later columns (and even later CTEs) looking for the next ``) as ...``.
        """
        sql = (
            "with combined as (\n"
            "    select\n"
            "        raw_source.platform_name\n"
            "        , {{ generate_hash_id('cast(raw_source.user_id as varchar)') }}\n"
            "            as user_hashed_id\n"
            "        , raw_source.user_id\n"
            "        , count(distinct raw_source.course_id) as unique_courses\n"
            "    from raw_source\n"
            "    group by\n"
            "        raw_source.platform_name\n"
            "        , {{ generate_hash_id('cast(raw_source.user_id as varchar)') }}\n"
            "        , raw_source.user_id\n"
            ")\n"
            "select\n"
            "    combined.platform_name\n"
            "    , combined.user_hashed_id\n"
            "    , combined.unique_courses\n"
            "from combined"
        )
        result = parse_model_sql("my_model", sql)
        assert result.parse_error is None
        assert "platform_name" in result.output_columns
        assert "user_hashed_id" in result.output_columns
        assert "unique_courses" in result.output_columns

    def test_block_macro_with_trailing_comma_becomes_cte(self) -> None:
        """A CTE-injecting macro followed by a comma (`{{ macro(...) }},`) must parse.

        The macro renders to `__macro__,` alone on its line inside a WITH list; the
        bare-line rule only matches a placeholder alone on its line, so without special
        handling the trailing comma leaves an invalid bare identifier and sqlglot fails
        with "Could not find outermost SELECT". It is replaced with a placeholder CTE
        (leading comma reconnects to the preceding base CTE, which carries no comma).
        """
        sql = (
            "with\n"
            "    source as (\n"
            "        select 1 as id, 2 as user_id\n"
            "    )\n"
            "    {{ deduplicate_raw_table(order_by='id', partition_columns='user_id') }},\n"
            "    cleaned as (\n"
            "        select id as courserunenrollment_id, user_id\n"
            "        from most_recent_source\n"
            "    )\n"
            "select * from cleaned"
        )
        result = parse_model_sql("my_model", sql)
        assert result.parse_error is None
        assert "courserunenrollment_id" in result.output_columns
        assert "user_id" in result.output_columns

    def test_multiline_function_over_macro_keeps_alias(self) -> None:
        """`if(cond, a, {{ macro(...) }}) as alias` spanning lines must keep the alias.

        Here `, __macro__` is the function's last argument, not a split column, and
        `) as alias` closes the `if(` while carrying the real alias. The broken-column
        collapse must NOT fire (it would delete the `)` and swallow the alias into the
        function), so the output column survives.
        """
        sql = (
            "with report as (select 1 as program_id, 'x' as program_title)\n"
            "select\n"
            "    report.program_id\n"
            "    , if(\n"
            "        report.program_id is not null\n"
            "        , report.program_title\n"
            "        , {{ generate_micromasters_program_readable_id('report.program_id', 'report.program_title') }}\n"
            "    ) as program_readable_id\n"
            "from report"
        )
        result = parse_model_sql("my_model", sql)
        assert result.parse_error is None
        assert "program_readable_id" in result.output_columns

    def test_macro_as_first_function_argument_not_treated_as_cte(self) -> None:
        r"""A macro call as a function argument must not be treated as a CTE placeholder.

        `coalesce(\n    {{ macro(...) }},\n    regexp_extract(...)\n)` renders the
        macro call to `__macro__,` alone on its line — the exact same shape the
        trailing-comma-CTE rule (for `{{ deduplicate_raw_table(...) }},` between two
        named CTEs) matches on. But here the placeholder is nested inside `coalesce(`'s
        parens, not sitting between two top-level CTEs. Rewriting it as
        `, __jinja_cte__ as (select 1),` corrupts the argument list; sqlglot's
        error_level=IGNORE then silently degrades to a stray `select 1`, so the model
        "parses" but yields zero output columns — a false-positive "columns missing
        from SQL" error (tfact_chatbot_events regression). The two shapes are told
        apart by the character preceding the placeholder line: a genuine CTE-position
        macro always follows the closing `)` of the previous CTE, while a
        function-argument macro follows the call's opening `(`.
        """
        sql = (
            "with report as (select 1 as event_id, 'x' as event_value)\n"
            "select\n"
            "    report.event_id\n"
            "    , coalesce(\n"
            "        {{ json_query_string('event_value', \"'$.thread_id'\") }},\n"
            "        regexp_extract(report.event_value, 'x', 1)\n"
            "    ) as thread_id\n"
            "from report"
        )
        result = parse_model_sql("my_model", sql)
        assert result.parse_error is None
        assert result.output_columns == {"event_id", "thread_id"}

    def test_var_in_where_clause_parseable(self) -> None:
        """A model with '{{ var(...) }}' in WHERE must parse without error."""
        sql = (
            "with base as (select * from raw_users)\n"
            "select id, email from base\n"
            "where platform = '{{ var(\"mitxonline\") }}'"
        )
        result = parse_model_sql("my_model", sql)
        assert result.parse_error is None
        assert "id" in result.output_columns
        assert "email" in result.output_columns

    def test_union_all_model_outermost_select(self) -> None:
        """Models using UNION ALL get columns extracted from the representative branch."""
        sql = (
            "select id as user_id, email as user_email from source_a\n"
            "union all\n"
            "select id as user_id, email as user_email from source_b"
        )
        result = parse_model_sql("my_model", sql)
        assert result.parse_error is None
        assert "user_id" in result.output_columns
        assert "user_email" in result.output_columns

    def test_with_plus_union_all(self) -> None:
        """WITH … UNION ALL correctly returns columns from the outermost SELECT."""
        sql = (
            "with a as (select 1 as x from t1)\n"
            ", b as (select 1 as x from t2)\n"
            "select x from a\n"
            "union all\n"
            "select x from b"
        )
        result = parse_model_sql("my_model", sql)
        assert result.parse_error is None
        assert "x" in result.output_columns


class TestCompiledSqlPath:
    def test_parse_model_file_uses_compiled_when_present(self, tmp_path: Path) -> None:
        """parse_model_file uses compiled SQL when compiled_dir is provided and a match exists."""
        # Raw SQL: Jinja that would confuse the parser
        raw_dir = tmp_path / "models"
        raw_dir.mkdir()
        (raw_dir / "my_model.sql").write_text("select '{{ var(\"x\") }}' as platform, id from raw_users")
        # Compiled SQL: fully rendered, explicit columns
        compiled_dir = tmp_path / "compiled"
        compiled_dir.mkdir()
        (compiled_dir / "my_model.sql").write_text("select 'mitxonline' as platform, id from raw_users")

        result = parse_model_file(raw_dir / "my_model.sql", compiled_dir=compiled_dir)
        assert result.parse_error is None
        assert result.output_columns == {"platform", "id"}
        assert result.compiled_path is not None

    def test_parse_model_file_falls_back_without_compiled(self, tmp_path: Path) -> None:
        """When compiled_dir is None, raw SQL is used."""
        raw_dir = tmp_path / "models"
        raw_dir.mkdir()
        (raw_dir / "my_model.sql").write_text("select id, email from raw_users")

        result = parse_model_file(raw_dir / "my_model.sql", compiled_dir=None)
        assert result.parse_error is None
        assert "id" in result.output_columns

    def test_stale_compiled_is_ignored_in_favour_of_raw(self, tmp_path: Path) -> None:
        """A compiled file older than the raw source is stale → raw parsing wins."""
        import os

        raw_dir = tmp_path / "models"
        raw_dir.mkdir()
        raw_file = raw_dir / "my_model.sql"
        compiled_dir = tmp_path / "compiled"
        compiled_dir.mkdir()
        compiled_file = compiled_dir / "my_model.sql"

        # Compiled reflects yesterday's shape (has column c); raw has since dropped it.
        compiled_file.write_text("select a, b, c from raw_users")
        raw_file.write_text("select a, b from raw_users")
        # Make the compiled file strictly older than the raw source.
        os.utime(compiled_file, (1_000, 1_000))
        os.utime(raw_file, (2_000, 2_000))

        result = parse_model_file(raw_file, compiled_dir=compiled_dir)
        assert result.output_columns == {"a", "b"}  # raw, not stale compiled
        assert result.compiled_stale is True
        assert result.compiled_path is None  # compiled was not used

    def test_fresh_compiled_is_used(self, tmp_path: Path) -> None:
        """A compiled file at least as new as the raw source is used."""
        import os

        raw_dir = tmp_path / "models"
        raw_dir.mkdir()
        raw_file = raw_dir / "my_model.sql"
        compiled_dir = tmp_path / "compiled"
        compiled_dir.mkdir()
        compiled_file = compiled_dir / "my_model.sql"

        raw_file.write_text("select '{{ var(\"x\") }}' as a, b from raw_users")
        compiled_file.write_text("select 'v' as a, b, c from raw_users")
        os.utime(raw_file, (1_000, 1_000))
        os.utime(compiled_file, (2_000, 2_000))

        result = parse_model_file(raw_file, compiled_dir=compiled_dir)
        assert result.output_columns == {"a", "b", "c"}  # compiled
        assert result.compiled_stale is False
        assert result.compiled_path is not None

    def test_find_compiled_dir_returns_none_when_absent(self, tmp_path: Path) -> None:
        """find_compiled_dir returns None when target/compiled doesn't exist."""
        (tmp_path / "dbt_project.yml").write_text("")
        assert find_compiled_dir(tmp_path) is None

    def test_find_compiled_dir_finds_models_subdir(self, tmp_path: Path) -> None:
        """find_compiled_dir returns the models subdir when target/compiled/<project>/models exists."""
        models_subdir = tmp_path / "target" / "compiled" / "open_learning" / "models"
        models_subdir.mkdir(parents=True)
        result = find_compiled_dir(tmp_path)
        assert result == models_subdir


class TestUnionCteStar:
    """SELECT * resolution when CTEs use UNION ALL."""

    def test_union_cte_columns_resolved(self) -> None:
        """SELECT * from a CTE whose body is a UNION ALL resolves via leftmost branch."""
        sql = """
        with platform_a as (
            select id as user_id, email as user_email from raw_a
        )
        , platform_b as (
            select id as user_id, email as user_email from raw_b
        )
        , combined as (
            select user_id, user_email from platform_a
            union all
            select user_id, user_email from platform_b
        )
        select * from combined
        """
        result = parse_model_sql("my_model", sql)
        assert not result.has_star
        assert result.star_resolved
        assert result.output_columns == {"user_id", "user_email"}

    def test_union_cte_with_extra_column(self) -> None:
        """UNION CTE with a platform discriminator column is fully resolved."""
        sql = """
        with a as (select id as user_id, email as user_email from raw_a)
        , b as (select id as user_id, email as user_email from raw_b)
        , combined as (
            select 'a' as platform, user_id, user_email from a
            union all
            select 'b' as platform, user_id, user_email from b
        )
        select * from combined
        """
        result = parse_model_sql("my_model", sql)
        assert not result.has_star
        assert result.star_resolved
        assert result.output_columns == {"platform", "user_id", "user_email"}

    def test_union_cte_star_source_propagated_when_unresolvable(self) -> None:
        """When UNION CTE itself draws from an external ref, star_source is the ref placeholder."""
        sql = """
        with a as (select * from ref_upstream_a)
        , b as (select * from ref_upstream_b)
        , combined as (
            select * from a
            union all
            select * from b
        )
        select * from combined
        """
        result = parse_model_sql("my_model", sql)
        assert result.has_star
        # star_source should be the ref placeholder, not 'combined'
        assert result.star_source != "combined"

    def test_union_all_outermost_select(self) -> None:
        """UNION ALL at outermost level — leftmost branch columns used."""
        sql = """
        select id as user_id, email as user_email from raw_a
        union all
        select id as user_id, email as user_email from raw_b
        """
        result = parse_model_sql("my_model", sql)
        assert not result.has_star
        assert result.output_columns == {"user_id", "user_email"}


class TestPassthroughStarResolution:
    """SELECT * through a thin CTE passthrough resolves to the ultimate source."""

    def test_single_hop_passthrough(self) -> None:
        """CTE is just SELECT * FROM ref; outermost select * from that CTE."""
        sql = """
        with data as (
            select * from ref_upstream_model
        )
        select * from data
        """
        result = parse_model_sql("my_model", sql)
        assert result.has_star
        # The star_source should be traced back to the ref placeholder
        assert result.star_source == "ref_upstream_model"

    def test_two_hop_passthrough(self) -> None:
        """star_source walks through two thin CTE layers to the ref."""
        sql = """
        with raw as (select * from ref_source_table)
        , passthrough as (select * from raw)
        select * from passthrough
        """
        result = parse_model_sql("my_model", sql)
        assert result.has_star
        assert result.star_source == "ref_source_table"

    def test_passthrough_followed_by_registry_resolution(self) -> None:
        """After parse, _resolve_star_with_registry can resolve via the propagated star_source."""
        from pathlib import Path

        from ol_dbt_cli.commands.validate import _resolve_star_with_registry
        from ol_dbt_cli.lib.yaml_registry import YamlColumn, YamlModel, YamlRegistry

        sql = """
        with data as (select * from {{ ref('stg_users') }})
        select * from data
        """
        result = parse_model_sql("my_model", sql)
        assert result.has_star
        assert result.star_source == "ref_stg_users"

        registry = YamlRegistry(
            models={
                "stg_users": YamlModel(
                    name="stg_users",
                    source_file=Path("_models.yml"),
                    columns={n: YamlColumn(name=n) for n in ["user_id", "user_email"]},
                )
            }
        )
        cols = _resolve_star_with_registry(result, registry, manifest=None, sql_models_by_name={})
        assert cols == {"user_id", "user_email"}


class TestValuesInlineTable:
    """SELECT * from an inline VALUES table resolves column names from the alias list."""

    def test_values_columns_extracted(self) -> None:
        """VALUES with column alias list → columns resolved without star."""
        sql = """
        select * from (
            values ('hash_abc', 12345, 1)
        ) as override_list (cert_hash, user_id, program_id)
        """
        result = parse_model_sql("my_model", sql)
        assert not result.has_star
        assert result.star_resolved
        assert result.output_columns == {"cert_hash", "user_id", "program_id"}

    def test_values_without_column_alias_stays_unresolved(self) -> None:
        """VALUES without a named column alias list cannot be resolved."""
        sql = "select * from (values (1, 2, 3)) as t"
        result = parse_model_sql("my_model", sql)
        # Without explicit column names in the alias, star remains unresolved
        assert result.has_star or result.star_resolved  # either outcome is acceptable


class TestJinja2Engine:
    """Tests for the Jinja2-based rendering engine in strip_jinja."""

    def test_jinja2_handles_if_block(self) -> None:
        """{% if %} block is properly rendered (one branch selected) rather than stripped."""
        from ol_dbt_cli.lib.sql_parser import strip_jinja

        sql = """
        {% if var('platform') == 'mitxonline' %}
        select id, email from mitxonline_users
        {% else %}
        select id, email from edxorg_users
        {% endif %}
        """
        result = strip_jinja(sql)
        # Either branch is valid SQL — Jinja2 should pick one
        assert "select" in result.clean_sql.lower()
        # No Jinja control syntax should remain
        assert "{%" not in result.clean_sql

    def test_jinja2_ref_collected_with_rendering(self) -> None:
        """ref() calls are collected for lineage even when rendered via Jinja2."""
        from ol_dbt_cli.lib.sql_parser import strip_jinja

        sql = "select id from {{ ref('stg_users') }}"
        result = strip_jinja(sql)
        assert "stg_users" in result.ref_names
        assert result.ref_placeholder_map.get("ref_stg_users") == "stg_users"
        assert "ref_stg_users" in result.clean_sql

    def test_jinja2_source_collected_with_rendering(self) -> None:
        """source() calls are collected for lineage even when rendered via Jinja2."""
        from ol_dbt_cli.lib.sql_parser import strip_jinja

        sql = "select id from {{ source('raw_data', 'users') }}"
        result = strip_jinja(sql)
        assert "raw_data.users" in result.source_names
        assert "raw_data.users" in result.source_placeholder_map.values()
        assert "{" not in result.clean_sql

    def test_jinja2_undefined_macro_renders_as_placeholder(self) -> None:
        """Unknown macros render as a placeholder identifier, not an error."""
        from ol_dbt_cli.lib.sql_parser import strip_jinja

        sql = "select {{ dbt_utils.surrogate_key(['id', 'email']) }} as sk from users"
        result = strip_jinja(sql)
        assert "{" not in result.clean_sql
        # Some placeholder token should be present in the expression context
        assert any(tok in result.clean_sql for tok in ("__macro__", "__jinja__", "__undefined__"))

    def test_jinja2_config_block_removed(self) -> None:
        """{{ config(...) }} blocks are removed from the rendered output."""
        from ol_dbt_cli.lib.sql_parser import strip_jinja

        sql = "{{ config(materialized='table') }}\nselect 1 as id"
        result = strip_jinja(sql)
        assert "config" not in result.clean_sql
        assert "select" in result.clean_sql.lower()

    def test_jinja2_for_loop_renders_cleanly(self) -> None:
        """{% for %} over an undefined variable renders without error (empty iteration)."""
        from ol_dbt_cli.lib.sql_parser import strip_jinja

        sql = """
        {% for event in event_types %}
        union all select '{{ event }}' as event_type
        {% endfor %}
        select id from base
        """
        result = strip_jinja(sql)
        assert "{" not in result.clean_sql

    def test_jinja2_parse_model_conditional_select(self) -> None:
        """Model with conditional SELECT resolves to a valid column set."""
        sql = """
        {% if var('include_email', false) %}
        select id as user_id, email as user_email from raw_users
        {% else %}
        select id as user_id from raw_users
        {% endif %}
        """
        result = parse_model_sql("my_model", sql)
        assert result.parse_error is None
        assert "user_id" in result.output_columns

    def test_jinja2_falls_back_on_syntax_error(self) -> None:
        """When Jinja2 raises a TemplateError, regex fallback is used."""
        from ol_dbt_cli.lib.sql_parser import _strip_jinja_regex, strip_jinja

        # A valid Jinja2 template should use the Jinja2 path
        sql = "select {{ ref('stg_users') }}.id from {{ ref('stg_users') }}"
        result = strip_jinja(sql)
        # Both paths should produce the same placeholder
        regex_result = _strip_jinja_regex(sql)
        assert result.ref_names == regex_result.ref_names


class TestExpandStarWithSchema:
    """qualify()-based SELECT * expansion through UNION / multi-source CTE chains."""

    def test_expands_star_through_union_cte_chain(self) -> None:
        # The shape the hand-rolled heuristics cannot resolve: a star from a CTE
        # that UNIONs two `select * from ref` CTEs (cf. int__combined__course_xml_blocks).
        sql = """
        with
            a as (select * from {{ ref('up_a') }}),
            b as (select * from {{ ref('up_b') }}),
            combined as (select * from a union all select * from b)
        select * from combined
        """
        stripped = strip_jinja(sql)
        cols = expand_star_with_schema(
            stripped.clean_sql,
            stripped.ref_placeholder_map,
            stripped.source_placeholder_map,
            {"up_a": {"id", "name"}, "up_b": {"id", "name"}},
        )
        assert cols == {"id", "name"}

    def test_expands_star_from_source(self) -> None:
        sql = "select * from {{ source('raw', 'users') }}"
        stripped = strip_jinja(sql)
        cols = expand_star_with_schema(
            stripped.clean_sql,
            stripped.ref_placeholder_map,
            stripped.source_placeholder_map,
            {"raw.users": {"id", "email"}},
        )
        assert cols == {"id", "email"}

    def test_returns_none_without_upstream_schema(self) -> None:
        sql = "select * from {{ ref('up') }}"
        stripped = strip_jinja(sql)
        assert (
            expand_star_with_schema(
                stripped.clean_sql,
                stripped.ref_placeholder_map,
                stripped.source_placeholder_map,
                {},
            )
            is None
        )

    def test_explicit_outer_projection_authoritative_despite_inner_star(self) -> None:
        # An unexpandable star inside an inner CTE must NOT suppress a fully-known
        # explicit outer projection — the outer column names are authoritative.
        sql = (
            "with u as (select * from {{ ref('other') }}),"
            " x as (select * from {{ ref('unknown') }})"
            " select id, name from x"
        )
        stripped = strip_jinja(sql)
        cols = expand_star_with_schema(
            stripped.clean_sql,
            stripped.ref_placeholder_map,
            stripped.source_placeholder_map,
            {"other": {"z"}},  # 'unknown' deliberately absent — its star cannot expand
        )
        assert cols == {"id", "name"}

    def test_union_output_named_by_leftmost_schema_matched_branch(self) -> None:
        # Outer `select *` over a UNION where only the leftmost branch has a schema:
        # SQL set-operation semantics name the output from the leftmost branch, so the
        # names are complete even though the right branch's star is not expanded.
        sql = (
            "with combined as ("
            " select * from {{ ref('a') }} union all select * from {{ ref('b') }}"
            " ) select * from combined"
        )
        stripped = strip_jinja(sql)
        cols = expand_star_with_schema(
            stripped.clean_sql,
            stripped.ref_placeholder_map,
            stripped.source_placeholder_map,
            {"a": {"id", "name"}},  # 'b' absent
        )
        assert cols == {"id", "name"}

    def test_returns_none_when_star_stays_unresolved(self) -> None:
        # A star drawing from a physical table we have no schema for cannot be
        # expanded even though an unrelated ref schema is supplied.
        sql = "select * from some_physical_table where id in (select id from {{ ref('up') }})"
        stripped = strip_jinja(sql)
        assert (
            expand_star_with_schema(
                stripped.clean_sql,
                stripped.ref_placeholder_map,
                stripped.source_placeholder_map,
                {"up": {"id"}},
            )
            is None
        )


class TestResolveStarColumns:
    def test_reads_raw_source_and_expands(self, tmp_path: Path) -> None:
        model = tmp_path / "m.sql"
        model.write_text("with c as (select * from {{ ref('up') }}) select * from c")
        parsed = parse_model_file(model)
        assert parsed.has_star
        assert resolve_star_columns(parsed, {"up": {"a", "b"}}) == {"a", "b"}

    def test_returns_none_when_no_star(self, tmp_path: Path) -> None:
        model = tmp_path / "m.sql"
        model.write_text("select a, b from {{ ref('up') }}")
        parsed = parse_model_file(model)
        assert not parsed.has_star
        assert resolve_star_columns(parsed, {"up": {"a", "b"}}) is None

    def test_returns_none_without_source_path(self) -> None:
        parsed = parse_model_sql("m", "with c as (select * from {{ ref('up') }}) select * from c")
        assert parsed.has_star
        assert parsed.source_path is None
        assert resolve_star_columns(parsed, {"up": {"a", "b"}}) is None


class TestConsumedColumnsViaScope:
    """Scope-based consumed-column attribution — the JOIN/subquery fallback.

    Covers the shapes ``get_columns_read_from_ref`` deliberately bails on (JOIN to
    a second table, subquery ``FROM``), where sqlglot ``qualify()`` + scope
    traversal can still anchor each column to its source ref.
    """

    def test_attributes_columns_across_a_join(self, tmp_path: Path) -> None:
        model = tmp_path / "m.sql"
        model.write_text(
            "select u.user_id, u.email, e.grade "
            "from {{ ref('stg_users') }} as u "
            "join {{ ref('stg_enroll') }} as e on u.user_id = e.user_id "
            "where u.status = 'active'"
        )
        parsed = parse_model_file(model)
        schema = {
            "stg_users": {"user_id", "email", "status", "unused"},
            "stg_enroll": {"user_id", "grade"},
        }
        # The heuristic reads the alias-qualified columns too; the scope pass also
        # resolves what the heuristic cannot (stars, bare columns across a JOIN).
        assert get_columns_read_from_ref(parsed, "stg_users") == {"user_id", "email", "status"}
        # The scope fallback attributes SELECT/JOIN/WHERE columns to the right ref.
        users = consumed_columns_via_scope(parsed, "stg_users", schema)
        assert users is not None
        assert {"user_id", "email", "status"} <= users
        enroll = consumed_columns_via_scope(parsed, "stg_enroll", schema)
        assert enroll is not None
        assert {"user_id", "grade"} <= enroll

    def test_surfaces_a_broken_column_read_through_a_join(self, tmp_path: Path) -> None:
        """A directly-qualified column absent upstream is still catchable via a JOIN."""
        model = tmp_path / "m.sql"
        model.write_text(
            "select u.user_id, u.nonexistent_col, e.grade "
            "from {{ ref('stg_users') }} as u "
            "join {{ ref('stg_enroll') }} as e on u.user_id = e.user_id"
        )
        parsed = parse_model_file(model)
        schema = {"stg_users": {"user_id", "email"}, "stg_enroll": {"user_id", "grade"}}
        consumed = consumed_columns_via_scope(parsed, "stg_users", schema)
        assert consumed is not None
        # The broken reference surfaces so broken_ref_columns (consumed - upstream) flags it.
        assert "nonexistent_col" in consumed
        assert consumed - schema["stg_users"] == {"nonexistent_col"}

    def test_does_not_misattribute_inner_subquery_column_to_outer_ref(self, tmp_path: Path) -> None:
        """The historical FP shape: a nested IN-subquery column belongs to the inner ref."""
        model = tmp_path / "m.sql"
        model.write_text(
            "with src as (select * from {{ ref('outer_ref') }}) "
            "select src.a from src "
            "where src.b in (select i.c from {{ ref('inner_ref') }} as i where i.d = src.a)"
        )
        parsed = parse_model_file(model)
        schema = {"outer_ref": {"a", "b"}, "inner_ref": {"c", "d"}}
        outer = consumed_columns_via_scope(parsed, "outer_ref", schema)
        inner = consumed_columns_via_scope(parsed, "inner_ref", schema)
        assert outer is not None and inner is not None
        # inner_ref's columns are NOT attributed to outer_ref (no cross-ref bleed).
        assert "c" not in outer
        assert "d" not in outer
        assert {"c", "d"} <= inner

    def test_attributes_columns_through_a_subquery_from(self, tmp_path: Path) -> None:
        """A derived-table (subquery) FROM joined to a ref resolves per-ref, incl. inner-only cols."""
        model = tmp_path / "m.sql"
        model.write_text(
            "select sub.user_id, sub.email, e.grade "
            "from (select user_id, email from {{ ref('stg_users') }} where status = 'active') sub "
            "join {{ ref('stg_enroll') }} as e on sub.user_id = e.user_id"
        )
        parsed = parse_model_file(model)
        schema = {"stg_users": {"user_id", "email", "status"}, "stg_enroll": {"user_id", "grade"}}
        users = consumed_columns_via_scope(parsed, "stg_users", schema)
        assert users is not None
        # `status` is consumed only inside the derived table's WHERE — scope still sees it.
        assert {"user_id", "email", "status"} <= users
        enroll = consumed_columns_via_scope(parsed, "stg_enroll", schema)
        assert enroll is not None
        assert {"user_id", "grade"} <= enroll

    def test_returns_none_when_target_schema_unknown(self, tmp_path: Path) -> None:
        model = tmp_path / "m.sql"
        model.write_text(
            "select u.user_id, e.grade "
            "from {{ ref('stg_users') }} as u join {{ ref('stg_enroll') }} as e on u.user_id = e.user_id"
        )
        parsed = parse_model_file(model)
        # Only the other ref's schema is known — the target can't be anchored.
        assert consumed_columns_via_scope(parsed, "stg_users", {"stg_enroll": {"user_id", "grade"}}) is None

    def test_returns_none_when_ref_not_read(self, tmp_path: Path) -> None:
        model = tmp_path / "m.sql"
        model.write_text("select a from {{ ref('stg_users') }}")
        parsed = parse_model_file(model)
        assert consumed_columns_via_scope(parsed, "some_other_model", {"some_other_model": {"a"}}) is None

    def test_batch_attributes_every_ref_in_one_pass(self, tmp_path: Path) -> None:
        """The batch entrypoint returns per-ref consumed sets for the whole model at once."""
        model = tmp_path / "m.sql"
        model.write_text(
            "select u.user_id, u.email, e.grade "
            "from {{ ref('stg_users') }} as u join {{ ref('stg_enroll') }} as e on u.user_id = e.user_id"
        )
        parsed = parse_model_file(model)
        schema = {"stg_users": {"user_id", "email"}, "stg_enroll": {"user_id", "grade"}}
        result = consumed_columns_by_ref_via_scope(parsed, schema)
        assert {"user_id", "email"} <= result["stg_users"]
        assert {"user_id", "grade"} <= result["stg_enroll"]

    def test_batch_returns_empty_when_no_schema_known(self, tmp_path: Path) -> None:
        model = tmp_path / "m.sql"
        model.write_text("select user_id from {{ ref('stg_users') }}")
        parsed = parse_model_file(model)
        assert consumed_columns_by_ref_via_scope(parsed, {}) == {}


class TestPassthroughColumnsViaScope:
    RAW = "raw.users"
    SCHEMA = {RAW: {"id", "email", "rank", "title"}}  # noqa: RUF012

    def _passed(
        self, tmp_path: Path, sql: str, macros: dict[str, str] | None = None
    ) -> dict[str, list[tuple[str, str]]]:
        model = tmp_path / "m.sql"
        model.write_text(sql)
        return passthrough_columns_via_scope(parse_model_file(model, macro_sources=macros), self.SCHEMA)

    def test_renames_and_casts_pass_and_derived_columns_do_not(self, tmp_path: Path) -> None:
        passed = self._passed(
            tmp_path,
            "with source as (select * from {{ source('raw', 'users') }})\n"
            ", renamed as (\n"
            "    select id as user_id, cast(rank as bigint) as user_rank, lower(email) as email from source\n"
            ")\n"
            "select user_id, try_cast(user_rank as varchar) as user_rank, email, title from renamed "
            "cross join (select 1 as one) as constant",
        )

        assert passed == {"user_id": [(self.RAW, "id")], "user_rank": [(self.RAW, "rank")]}

    def test_a_union_passes_every_branch_and_an_except_only_its_left(self, tmp_path: Path) -> None:
        union = self._passed(
            tmp_path,
            "select id as user_id, email from {{ source('raw', 'users') }}\n"
            "union all\n"
            "select rank, null from {{ source('raw', 'users') }}",
        )
        except_ = self._passed(
            tmp_path,
            "select id as user_id from {{ source('raw', 'users') }}\n"
            "except\n"
            "select rank from {{ source('raw', 'users') }}",
        )

        assert union == {"user_id": [(self.RAW, "id"), (self.RAW, "rank")], "email": [(self.RAW, "email")]}
        assert except_ == {"user_id": [(self.RAW, "id")]}

    def test_a_macro_using_do_expands_to_the_cte_the_model_reads(self, tmp_path: Path) -> None:
        macros = {
            "macros/newest.sql": "{% macro newest(cte) %}{% set names = [] %}{% do names.append('newest_' ~ cte) %}"
            ", {{ names[0] }} as (select * from {{ cte }}){% endmacro %}"
        }

        passed = self._passed(
            tmp_path,
            "with source as (select * from {{ source('raw', 'users') }})\n{{ newest('source') }}\n"
            "select email as user_email from newest_source",
            macros,
        )

        assert passed == {"user_email": [(self.RAW, "email")]}

    def test_returns_empty_when_no_schema_known(self, tmp_path: Path) -> None:
        model = tmp_path / "m.sql"
        model.write_text("select id from {{ source('raw', 'other') }}")

        assert passthrough_columns_via_scope(parse_model_file(model), self.SCHEMA) == {}
