{#
  starrocks_statement_timeout: a `set` statement for the project's pre-hook that
  holds a model's or snapshot's statements to
  var('starrocks_statement_timeout_seconds') on StarRocks, and nothing on other
  engines (dbt skips a hook that renders empty).

  StarRocks' own insert_timeout is 4 hours. On 2026-12-30 tfact_certificate, which
  builds in under a minute, hung until that limit and held the whole build for it.

  It lasts for the node: dbt closes the connection after each one. Tests don't run
  hooks, so starrocks__get_test_sql applies the same var as a hint.
#}
{% macro starrocks_statement_timeout() %}
    {%- if target.type == 'starrocks' -%}
        set insert_timeout = {{ var('starrocks_statement_timeout_seconds') | int }}
    {%- endif -%}
{% endmacro %}
