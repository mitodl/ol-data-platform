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
    StarRocks writes the text Trino does, so a column that Trino built and StarRocks
    continues holds one format, and a snapshot's check columns don't all change at the
    cutover. Checked against Trino 484, Trino's rules are:
    - a timestamp, a date, or a string with a space or no time ('2024-01-15 10:00:00'):
      milliseconds, rounded half up, no zone. Such a string's offset is dropped.
    - a string with a 'T' ('2024-01-15T10:00:00-05:00'): milliseconds, cut and not
      rounded, with the string's own offset, or Z for UTC and for no zone.
    That holds for YYYY-MM-DD dates and offsets from -12:00 to +14:00 written +HH:MM or
    +HHMM. Other strings (an offset of +05, a comma fraction, 2024/01/15) can give
    different text, or fail on one engine and not the other.
    typeof() is folded when the query is planned, so a datetime or date input runs only
    the cast and a string input only the parse. A failed parse returns NULL where Trino's
    from_iso8601_timestamp raises, so this raises where the parse is NULL for a non-NULL
    string (the rule cast_date_to_iso8601 and date_parse follow). The lambda binds the
    input so it is rendered once, cast to varchar because the branch typeof() drops still
    has to type-check against a datetime input.
#}
{% macro starrocks__cast_timestamp_to_iso8601(column_name, null_when=none) %}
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
                  , if(
                      timestamp_value regexp '^[0-9]+-[0-9]+-[0-9]+T'
                      , concat(
                          substr(
                              date_format(
                                  {{ starrocks_iso8601_wall_clock('timestamp_value') }}, '%Y-%m-%dT%H:%i:%s.%f'
                              ), 1, 23
                          )
                          , if(
                              coalesce({{ starrocks_iso8601_offset('timestamp_value') }}, '+00:00') in ('+00:00', '-00:00')
                              , 'Z'
                              , {{ starrocks_iso8601_offset('timestamp_value') }}
                          )
                      )
                      , {{ starrocks_datetime_to_millisecond_text(starrocks_iso8601_wall_clock('timestamp_value')) }}
                  )
                  , null
              )
              , [cast({{ column_name }} as varchar)]
          )[1]
      else {{ starrocks_datetime_to_millisecond_text('cast(' ~ column_name ~ ' as datetime)') }}
  end
{% endmacro %}

{# starrocks_datetime_to_millisecond_text: a DATETIME as Trino's to_iso8601 writes a
   timestamp(3) cast from it: rounded half up, no zone. Rounding the last half
   millisecond of year 9999 up leaves DATETIME's range and gives NULL, so that value is
   cut instead. #}
{% macro starrocks_datetime_to_millisecond_text(datetime_expr) -%}
    substr(
        date_format(
            coalesce(microseconds_add({{ datetime_expr }}, 500), {{ datetime_expr }}), '%Y-%m-%dT%H:%i:%s.%f'
        ), 1, 23
    )
{%- endmacro %}
