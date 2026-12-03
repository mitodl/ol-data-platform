{% macro diff_timestamptz_as_utc(column_name) %}
  {{ return(adapter.dispatch('diff_timestamptz_as_utc', 'open_learning')(column_name)) }}
{% endmacro %}

{#-
  For `ol-dbt diff` only: render a `timestamp with time zone` column as the
  plain `timestamp` of the same instant in UTC, so it compares equal to a
  zone-less column holding that instant.

  Trino writes zoned columns to Iceberg as `timestamptz`; StarRocks has no zoned
  type and writes them as `timestamp`. Compared directly, DuckDB casts the
  zone-less side into the SESSION zone (the machine's local zone on dev_local),
  so every value of a StarRocks-built table differs from its Trino-built twin by
  the local offset. Pinning the session to UTC instead would change what dev_local
  builds compute for cast(<timestamptz> as date), so the conversion is applied to
  the compared column only.
-#}
{% macro default__diff_timestamptz_as_utc(column_name) %}
  cast(at_timezone({{ column_name }}, 'UTC') as timestamp(6))
{%- endmacro %}

{% macro duckdb__diff_timestamptz_as_utc(column_name) %}
  timezone('UTC', {{ column_name }})
{%- endmacro %}

{#- StarRocks has no zoned type, so a column there is already zone-less. -#}
{% macro starrocks__diff_timestamptz_as_utc(column_name) %}
  {{ column_name }}
{%- endmacro %}
