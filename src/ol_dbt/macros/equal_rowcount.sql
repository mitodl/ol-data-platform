{#
    dbt_utils.equal_rowcount for Trino.

    dbt_utils groups by its constant join key by name (`group by
    id_dbtutils_test_equal_rowcount`), and Trino cannot group by a select alias,
    so the test fails with COLUMN_NOT_FOUND before it compares anything. This
    groups by the caller's columns only. A constant needs no grouping, and with
    no columns there is no group by at all.

    One difference from dbt_utils: with no columns, an empty model still gives
    a row with count 0, so an empty model against a non-empty one fails here.
    dbt_utils' `group by <constant>` returns no row from an empty model, the
    full join leaves diff_count null, and the test passes on DuckDB and
    StarRocks.

    dbt_project.yml sets no dispatch search order for dbt_utils, and without
    one dbt looks in this project before the package (the comment above its
    `dispatch` block says so). Only Trino picks this up; DuckDB and StarRocks
    keep the dbt_utils version. The signature copies dbt_utils 1.3's, so check
    it against the package's test_equal_rowcount when packages.yml moves
    dbt_utils past 1.3.
#}
{% macro trino__test_equal_rowcount(model, compare_model, group_by_columns) %}

{{ config(fail_calc = 'sum(coalesce(diff_count, 0))') }}

{%- if not execute -%}
    {{ return('') }}
{% endif %}

{% set select_gb_cols = '' %}
{% set join_gb_cols = '' %}
{% set groupby_gb_cols = '' %}
{% if group_by_columns|length() > 0 %}
  {% set select_gb_cols = group_by_columns|join(', ') + ', ' %}
  {% set join_gb_cols %}
    {% for c in group_by_columns %}
      and a.{{c}} = b.{{c}}
    {% endfor %}
  {% endset %}
  {% set groupby_gb_cols = 'group by ' + group_by_columns|join(',') %}
{% endif %}

{% set join_columns = ['id_dbtutils_test_equal_rowcount'] + group_by_columns %}

with a as (

    select
      {{select_gb_cols}}
      1 as id_dbtutils_test_equal_rowcount,
      count(*) as count_a
    from {{ model }}
    {{groupby_gb_cols}}

),
b as (

    select
      {{select_gb_cols}}
      1 as id_dbtutils_test_equal_rowcount,
      count(*) as count_b
    from {{ compare_model }}
    {{groupby_gb_cols}}

),
final as (

    select

        {% for c in join_columns -%}
          a.{{c}} as {{c}}_a,
          b.{{c}} as {{c}}_b,
        {% endfor %}

        count_a,
        count_b,
        abs(count_a - count_b) as diff_count

    from a
    full join b
    on
    a.id_dbtutils_test_equal_rowcount = b.id_dbtutils_test_equal_rowcount
    {{join_gb_cols}}

)

select * from final

{% endmacro %}

{#
    dbt_utils.equal_rowcount for StarRocks.

    StarRocks' abs() of a BIGINT returns LARGEINT, which the MySQL protocol
    sends as a string, so the test's failure count arrives as '0' and dbt
    rejects it ("'0' is not of type 'integer'") before comparing anything.
    This keeps the dbt_utils query and casts the failure count to bigint. The
    config call comes after the dbt_utils macro's own, so it is the one that
    sticks.
#}
{% macro starrocks__test_equal_rowcount(model, compare_model, group_by_columns) %}
{%- set sql = dbt_utils.default__test_equal_rowcount(model, compare_model, group_by_columns) -%}
{{ config(fail_calc = 'cast(sum(coalesce(diff_count, 0)) as bigint)') }}
{{ return(sql) }}
{% endmacro %}
