{#
    cast_timestamp_to_iso8601: a timestamp, or an ISO 8601 date-time string, as ISO 8601
    text. Fails the query where a non-NULL string cannot be read.
    StarRocks evaluates every CASE, if and coalesce branch for a batch of rows that take
    different branches, so a call in a branch also runs on the rows its guard skips. Pass
    that guard as `null_when`, a predicate with "{}" standing for the input (e.g.
    "lower({}) = 'null'"), as date_parse takes it. Trino and DuckDB ignore it.
#}
{% macro cast_timestamp_to_iso8601(column_name, null_when=none) %}
  {{ return(adapter.dispatch('cast_timestamp_to_iso8601', 'open_learning')(column_name, null_when)) }}
{% endmacro %}

{% macro trino__cast_timestamp_to_iso8601(column_name, null_when=none) %}
  case
       -- If the column is already a timestamp, convert to ISO 8601
        when try_cast({{ column_name }} AS timestamp) is not null
           then to_iso8601(try_cast({{ column_name }} AS timestamp))
        -- otherwise, convert to ISO 8601 from a string
        else to_iso8601(from_iso8601_timestamp(try_cast({{ column_name }} AS varchar)))
   end
{% endmacro %}

{% macro duckdb__cast_timestamp_to_iso8601(column_name, null_when=none) %}
  case
       -- If the column is already a timestamp, convert to ISO 8601
        when try_cast({{ column_name }} AS timestamp) is not null
           then strftime(try_cast({{ column_name }} AS timestamp), '%Y-%m-%dT%H:%M:%S.%fZ')
        -- otherwise, parse from string and convert to ISO 8601
        else strftime(strptime(try_cast({{ column_name }} AS varchar), '%Y-%m-%d %H:%M:%S'), '%Y-%m-%dT%H:%M:%S.%fZ')
   end
{% endmacro %}

{% macro default__cast_timestamp_to_iso8601(column_name, null_when=none) %}
  {# Default to Trino behavior for backward compatibility #}
  {{ return(trino__cast_timestamp_to_iso8601(column_name, null_when)) }}
{% endmacro %}

{#
    StarRocks: a string goes through starrocks_iso8601_to_utc_datetime, which applies its
    UTC offset, so '2024-01-15T10:00:00-05:00' is written 15:00Z, the instant Trino's
    from_iso8601_timestamp keeps. A bare cast(... as datetime) reads that string as 10:00
    and drops the offset. Trino reads a space-separated string with try_cast, which drops
    the offset, so for '2024-01-15 10:00:00-05:00' the engines differ by the offset; no
    string input carried a non-UTC offset in production on 2026-11-30.
    typeof() is folded when the query is planned, so a datetime or date input runs only
    the cast and a string input only the parse. A failed parse returns NULL where Trino's
    from_iso8601_timestamp raises, so this raises where the parse is NULL for a non-NULL
    string (the rule cast_date_to_iso8601 and date_parse follow). The lambda binds the
    input so it is rendered once, cast to varchar because the branch typeof() drops still
    has to type-check against a datetime input.
    %f writes 6-digit microseconds where Trino writes 3-digit milliseconds, and the output
    is always UTC with a Z, where Trino keeps a string's offset.
#}
{% macro starrocks__cast_timestamp_to_iso8601(column_name, null_when=none) %}
  date_format(
      case
          when typeof({{ column_name }}) in ('varchar', 'char')
              then array_map(
                  (timestamp_value) -> if(
                      assert_true(
                          timestamp_value is null
                          {%- if null_when is not none %}
                          or ({{ null_when | replace('{}', 'timestamp_value') }})
                          {%- endif %}
                          or {{ starrocks_iso8601_to_utc_datetime('timestamp_value') }} is not null
                          , 'value is not a timestamp or an ISO 8601 date-time string'
                      )
                      , {{ starrocks_iso8601_to_utc_datetime('timestamp_value') }}
                      , null
                  )
                  , [cast({{ column_name }} as varchar)]
              )[1]
          else cast({{ column_name }} as datetime)
      end
      , '%Y-%m-%dT%H:%i:%s.%fZ'
  )
{% endmacro %}
