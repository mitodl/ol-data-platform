{% macro regexp_replace_with_backreferences(column_name, pattern, trino_replacement) %}
  {{ return(adapter.dispatch('regexp_replace_with_backreferences', 'open_learning')(column_name, pattern, trino_replacement)) }}
{% endmacro %}

{% macro trino__regexp_replace_with_backreferences(column_name, pattern, trino_replacement) %}
  regexp_replace({{ column_name }}, {{ pattern }}, {{ trino_replacement }})
{% endmacro %}

{% macro default__regexp_replace_with_backreferences(column_name, pattern, trino_replacement) %}
  {# Default to Trino behavior for backward compatibility #}
  {{ return(trino__regexp_replace_with_backreferences(column_name, pattern, trino_replacement)) }}
{% endmacro %}

{% macro duckdb__regexp_replace_with_backreferences(column_name, pattern, trino_replacement) %}
  {# DuckDB's regexp_replace uses the RE2 engine (https://duckdb.org/docs/current/sql/functions/regular_expressions),
     whose replacement-string backreferences are \1, \2, ... rather than Trino's $1, $2, ...;
     translate the caller's Trino-style replacement string instead of asking every caller to
     write it twice. 'g' replaces every match, as Trino and StarRocks do. #}
  regexp_replace({{ column_name }}, {{ pattern }}, {{ trino_replacement | replace('$', '\\') }}, 'g')
{% endmacro %}

{% macro starrocks__regexp_replace_with_backreferences(column_name, pattern, trino_replacement) %}
  {# StarRocks' regexp_replace takes \1, \2, ... backreferences like DuckDB, but its string
     literals treat a backslash as an escape, so both the pattern and the replacement go
     through starrocks_string_literal. Without it '\d' reached the regex as 'd' and matched
     nothing, and '\1' reached it as a literal '1'. #}
  regexp_replace(
    {{ column_name }}
    , {{ starrocks_string_literal(pattern) }}
    , {{ starrocks_string_literal(trino_replacement | replace('$', '\\')) }}
  )
{% endmacro %}
