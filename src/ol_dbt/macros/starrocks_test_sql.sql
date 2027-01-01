{#
    dbt's test wrapper with a query_timeout hint. A data test is a SELECT, so
    StarRocks holds it to query_timeout (300 s by default, and no stack overrides
    it), while the model builds it checks are INSERTs held to insert_timeout.
    The compound-uniqueness tests on the edX.org, MITx Online and residential
    tracking-log user_activity tables group billions of rows and hit
    the 300 s limit in the first production parallel build (2026-12-15); they
    pass on Trino, which has no per-query timeout here. The hint gives every test
    the limit a model build gets (macro starrocks_statement_timeout).
#}
{% macro starrocks__get_test_sql(main_sql, fail_calc, warn_if, error_if, limit) -%}
    select
      {{ session_variables_hint({'query_timeout': var('starrocks_statement_timeout_seconds') | int}) }}
      {{ fail_calc }} as failures,
      {{ fail_calc }} {{ warn_if }} as should_warn,
      {{ fail_calc }} {{ error_if }} as should_error
    from (
      {{ main_sql }}
      {{ "limit " ~ limit if limit != none }}
    ) dbt_internal_test
{%- endmacro %}
