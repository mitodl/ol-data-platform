{#
    Cross-database compatibility macros for Trino, DuckDB, and StarRocks.

    These macros provide a unified interface for common SQL functions that have
    different implementations across database engines.
#}

{#
    json_extract_value: Cross-db extraction of a JSON value. On Trino and StarRocks this
    returns varchar (JSON-formatted text), NOT a native JSON value -- safe to select directly
    as a persisted model column. StarRocks cannot write a JSON column to an Iceberg table
    either ("Unsupported primitive column type JSON"). On DuckDB it returns a native JSON
    value.

    This replaces the Trino-specific: json_query(col, 'lax $.path')

    IMPORTANT (confirmed against a live Trino cluster): do not "fix" the Trino body to return a
    native JSON value. A live `json`-typed Trino value cannot be written to an Iceberg v2 table --
    it fails at write time with "Invalid schema for v2: ... variant is not supported until v3".
    Every current caller of this macro selects its result directly as an output column, so it
    must stay varchar on Trino. If you need a native JSON value for intra-query composition
    (e.g. feeding unnest_json_map/json_is_object) and never select the result as a persisted
    column, use json_extract_json instead.

    For extracting plain strings use json_query_string instead.

    Parameters:
      json_col: The column or expression containing JSON
      json_path: The JSON path (e.g., "'$.metadata'", "'$.value.name'")

    Usage:
      {{ json_extract_value('block_details', "'$.metadata'") }}
#}
{% macro json_extract_value(json_col, json_path) -%}
    {{ adapter.dispatch('json_extract_value', 'open_learning')(json_col, json_path) }}
{%- endmacro %}

{% macro default__json_extract_value(json_col, json_path) -%}
    {# Trino: json_query with lax mode returns varchar (JSON-formatted text), not a native JSON
       value. See the macro docstring above -- do not change this to return native JSON. #}
    json_query({{ json_col }}, 'lax {{ json_path | replace("'", "") }}')
{%- endmacro %}

{% macro duckdb__json_extract_value(json_col, json_path) -%}
    {# DuckDB: json_extract returns a JSON value (equivalent to Trino json_query without omit quotes) #}
    json_extract({{ json_col }}, {{ json_path }})
{%- endmacro %}

{% macro starrocks__json_extract_value(json_col, json_path) -%}
    {# StarRocks: json_extract does not exist; use json_query on a parsed JSON value #}
    {# json_string serializes the JSON value, so a string keeps its quotes as on Trino; a
       cast to varchar would unquote it #}
    json_string(json_query(parse_json({{ json_col }}), {{ json_path }}))
{%- endmacro %}


{#
    json_extract_json: Cross-db extraction of a JSON value as a native JSON-typed expression, for
    INTRA-QUERY composition only (e.g. feeding unnest_json_map/json_is_object). Do NOT select this
    directly as a persisted model column -- on Trino a live JSON value cannot be written to an
    Iceberg v2 table ("Invalid schema for v2: ... variant is not supported until v3"). For a
    column you select as output, use json_extract_value instead.

    Parameters:
      json_col: The column or expression containing JSON
      json_path: The JSON path (e.g., "'$.metadata'", "'$.value.name'")

    Usage:
      {{ unnest_json_map(json_extract_json('block_metadata', "'$.discussion_topics'"), 't', 'key', 'value') }}
#}
{% macro json_extract_json(json_col, json_path) -%}
    {{ adapter.dispatch('json_extract_json', 'open_learning')(json_col, json_path) }}
{%- endmacro %}

{% macro default__json_extract_json(json_col, json_path) -%}
    {# Trino: json_parse the varchar json_query result back into a native JSON value. `RETURNING
       json` is not a valid way to get there directly -- confirmed against a live Trino cluster,
       it errors with "Cannot output JSON value as json using formatting JSON" once the result
       flows into callers like unnest_json_map's map(varchar, json) cast or json_is_object's
       json_format(). This json_parse(json_query(...)) pattern is the same one already used by
       json_extract_varchar_array. #}
    json_parse(json_query({{ json_col }}, 'lax {{ json_path | replace("'", "") }}'))
{%- endmacro %}

{% macro duckdb__json_extract_json(json_col, json_path) -%}
    {# DuckDB: json_extract already returns a native JSON value #}
    json_extract({{ json_col }}, {{ json_path }})
{%- endmacro %}

{% macro starrocks__json_extract_json(json_col, json_path) -%}
    {# StarRocks: json_extract does not exist; use json_query on a parsed JSON value #}
    json_query(parse_json({{ json_col }}), {{ json_path }})
{%- endmacro %}


{% macro from_iso8601_timestamp(timestamp_str) -%}
    {{ adapter.dispatch('from_iso8601_timestamp', 'open_learning')(timestamp_str) }}
{%- endmacro %}

{% macro default__from_iso8601_timestamp(timestamp_str) -%}
    {#
        Trino: from_iso8601_timestamp() without a timezone offset in the string uses the
        session timezone, causing "Illegal instant due to time zone offset transition" for
        timestamps in DST gap hours (e.g. 2:xx AM on spring-forward day in America/New_York).

        iso8601_with_utc_default makes a zone-less string UTC, so this cannot happen.
    #}
    from_iso8601_timestamp({{ iso8601_with_utc_default(timestamp_str) }})
{%- endmacro %}

{#
    iso8601_with_utc_default: an ISO 8601 date-time ('T' or space between date and time) with
    no zone gets 'Z', and a bare date gets 'T00:00:00Z'. Anything else, e.g. a string with a
    zone, is unchanged.
    Nested regexp_replace keeps the argument (often itself a regexp_replace over a
    billion-row column) to a single evaluation.
#}
{% macro iso8601_with_utc_default(timestamp_str) -%}
    {{ regexp_replace_with_backreferences(
        regexp_replace_with_backreferences(
            timestamp_str, "'([T ][0-9]{2}(:[0-9]{2}(:[0-9]{2}([.,][0-9]+)?)?)?)$'", "'$1Z'"
        ),
        "'^([0-9]{4}-[0-9]{2}-[0-9]{2})$'", "'$1T00:00:00Z'"
    ) }}
{%- endmacro %}

{% macro duckdb__from_iso8601_timestamp(timestamp_str) -%}
    {# DuckDB: use strptime or cast #}
    cast({{ timestamp_str }} as timestamp)
{%- endmacro %}

{% macro starrocks__from_iso8601_timestamp(timestamp_str) -%}
    {{ starrocks_iso8601_to_utc_datetime(timestamp_str) }}
{%- endmacro %}

{#
    iso8601_local_date: the day an ISO 8601 string is written in, i.e. Trino's
    date(from_iso8601_timestamp(x)), which keeps the string's own zone. StarRocks'
    from_iso8601_timestamp returns UTC, so its date() would move a '22:30-04:00' event to
    the next day; staging text written by Trino keeps such offsets.
#}
{% macro iso8601_local_date(timestamp_str) -%}
    {{ adapter.dispatch('iso8601_local_date', 'open_learning')(timestamp_str) }}
{%- endmacro %}

{% macro default__iso8601_local_date(timestamp_str) -%}
    date({{ from_iso8601_timestamp(timestamp_str) }})
{%- endmacro %}

{% macro starrocks__iso8601_local_date(timestamp_str) -%}
    cast(substr({{ timestamp_str }}, 1, 10) as date)
{%- endmacro %}

{#
    starrocks_iso8601_to_utc_datetime: an ISO 8601 string as a DATETIME holding UTC
    wall-clock time, StarRocks' stand-in for Trino's timestamp with time zone (StarRocks
    has no zone-aware type, so tables it builds store Iceberg `timestamp`, not
    `timestamptz`). A '+HH:MM', '+HHMM' or '-HH:MM' offset is applied, so
    '2024-01-15T10:00:00-05:00' is 15:00, the instant Trino keeps. 'Z' and a string with
    no zone are UTC. A bare cast() of a column reads a string with an offset as its local
    time and drops the offset (measured on 4.1.7; a literal is folded at plan time and
    keeps it), so the zone and the 'T' are cut off first and the offset applied with
    convert_tz, and the result is cut to 26 characters (microseconds, the most DATETIME
    holds). An hour-only offset ('-05') is not read, and is dropped. StarRocks evaluates timestamp_str once however often it appears
    here (EXPLAIN lists it under "common expressions").

    date() of the result is the UTC day, where Trino's date() of a timestamp with time
    zone is the day in the string's own zone. They agree for UTC input.
#}
{% macro starrocks_iso8601_to_utc_datetime(timestamp_str) -%}
    convert_tz(
        {{ starrocks_iso8601_wall_clock(timestamp_str) }}
        , coalesce({{ starrocks_iso8601_offset(timestamp_str) }}, '+00:00')
        , '+00:00'
    )
{%- endmacro %}

{# starrocks_iso8601_wall_clock: an ISO 8601 string as a DATETIME holding the time as
   written, its UTC offset dropped. #}
{% macro starrocks_iso8601_wall_clock(timestamp_str) -%}
    cast(
        substr(
            replace(regexp_replace({{ timestamp_str }}, '([Zz]|[+-][0-9]{2}:?[0-9]{2})$', ''), 'T', ' ')
            , 1, 26
        ) as datetime
    )
{%- endmacro %}

{# starrocks_iso8601_offset: the trailing UTC offset of an ISO 8601 string as '+HH:MM', or
   NULL when it has none ('Z' or no zone). #}
{% macro starrocks_iso8601_offset(timestamp_str) -%}
    {%- set offset_pattern = "'([+-][0-9]{2}):?([0-9]{2})$'" -%}
    if(
        ({{ timestamp_str }}) regexp {{ offset_pattern }}
        , concat(
            regexp_extract({{ timestamp_str }}, {{ offset_pattern }}, 1)
            , ':'
            , regexp_extract({{ timestamp_str }}, {{ offset_pattern }}, 2)
        )
        , null
    )
{%- endmacro %}


{% macro from_iso8601_timestamp_nanos(timestamp_str) -%}
    {{ adapter.dispatch('from_iso8601_timestamp_nanos', 'open_learning')(timestamp_str) }}
{%- endmacro %}

{#
    Open edX logs times in UTC, and some tracking-log sources write them with no zone.
    Trino and DuckDB parse a zone-less string in the session time zone, so a build from an
    America/New_York client labelled UTC wall-clock times -04:00/-05:00 (about 1.9B
    production staging rows). Treat a zone-less string as UTC, as StarRocks does.
    StarRocks keeps microseconds (3.3.5+), so the 7th-9th fractional digits are cut.
#}
{% macro default__from_iso8601_timestamp_nanos(timestamp_str) -%}
    from_iso8601_timestamp_nanos({{ iso8601_with_utc_default(timestamp_str) }})
{%- endmacro %}

{% macro duckdb__from_iso8601_timestamp_nanos(timestamp_str) -%}
    {# DuckDB: max precision is microseconds; cast ISO 8601 string as timestamptz #}
    try_cast({{ iso8601_with_utc_default(timestamp_str) }} as timestamptz)
{%- endmacro %}

{% macro starrocks__from_iso8601_timestamp_nanos(timestamp_str) -%}
    {{ starrocks_iso8601_to_utc_datetime(timestamp_str) }}
{%- endmacro %}


{#
    surrogate_key_timestamptz: a timestamp-with-time-zone column as it goes into
    dbt_utils.generate_surrogate_key, which casts every field to varchar.

    Trino casts timestamp(9) with time zone to '2026-11-19 00:08:16.156297000 UTC', with the
    zone the source ISO 8601 string gave ('-04:00' stays '-04:00'; 'Z' and '+00:00' are UTC).
    StarRocks' datetime casts to '2026-11-19 00:08:16.156297', so the same event hashed to a
    different key. iso8601_expr is the staged ISO 8601 string, for its zone; a string with
    no zone (e.g. a studentmodule row's, built from a UTC timestamp) is UTC. Both engines
    now stage a zone-less raw time as Z, so the -04:00/-05:00 labels came only from Trino
    builds run in an Eastern session before from_iso8601_timestamp_nanos defaulted to UTC.

    StarRocks' timestamp_expr holds UTC (starrocks_iso8601_to_utc_datetime), so for a
    string with an offset it is moved back to that offset before formatting, as Trino
    prints the local time next to the offset.

    StarRocks keeps microseconds, so its text matches Trino's only while the 7th-9th
    fractional digits are 000. They were 000 on all 617,084 tfact_problem_events rows of
    2024-03-01..05 and 2026-11-18, checked 2026-11-20.
#}
{% macro surrogate_key_timestamptz(timestamp_expr, iso8601_expr) -%}
    {{ adapter.dispatch('surrogate_key_timestamptz', 'open_learning')(timestamp_expr, iso8601_expr) }}
{%- endmacro %}

{% macro default__surrogate_key_timestamptz(timestamp_expr, iso8601_expr) -%}
    {{ timestamp_expr }}
{%- endmacro %}

{% macro starrocks__surrogate_key_timestamptz(timestamp_expr, iso8601_expr) -%}
    {%- set zone -%}
        if(
            coalesce({{ starrocks_iso8601_offset(iso8601_expr) }}, '+00:00') in ('+00:00', '-00:00')
            , 'UTC'
            , {{ starrocks_iso8601_offset(iso8601_expr) }}
        )
    {%- endset -%}
    concat(
        date_format(
            if({{ zone }} = 'UTC', {{ timestamp_expr }}, convert_tz({{ timestamp_expr }}, '+00:00', {{ zone }}))
            , '%Y-%m-%d %H:%i:%s.%f'
        )
        , '000 '
        , {{ zone }}
    )
{%- endmacro %}


{% macro array_join(array_expr, delimiter, null_replacement='') -%}
    {{ adapter.dispatch('array_join', 'open_learning')(array_expr, delimiter, null_replacement) }}
{%- endmacro %}

{% macro default__array_join(array_expr, delimiter, null_replacement='') -%}
    {# Trino: native support #}
    {% if null_replacement %}
        array_join({{ array_expr }}, '{{ delimiter }}', '{{ null_replacement }}')
    {% else %}
        array_join({{ array_expr }}, '{{ delimiter }}')
    {% endif %}
{%- endmacro %}

{% macro duckdb__array_join(array_expr, delimiter, null_replacement='') -%}
    {# DuckDB: use array_to_string or list_aggr #}
    array_to_string({{ array_expr }}, '{{ delimiter }}')
{%- endmacro %}

{% macro starrocks__array_join(array_expr, delimiter, null_replacement='') -%}
    {# StarRocks: native support, including the 3rd null_replace_str arg #}
    {% if null_replacement %}
        array_join({{ array_expr }}, '{{ delimiter }}', '{{ null_replacement }}')
    {% else %}
        array_join({{ array_expr }}, '{{ delimiter }}')
    {% endif %}
{%- endmacro %}


{% macro regexp_like(string_expr, pattern) -%}
    {{ adapter.dispatch('regexp_like', 'open_learning')(string_expr, pattern) }}
{%- endmacro %}

{% macro default__regexp_like(string_expr, pattern) -%}
    {# Trino: native support #}
    regexp_like({{ string_expr }}, {{ pattern }})
{%- endmacro %}

{% macro duckdb__regexp_like(string_expr, pattern) -%}
    {# DuckDB: use regexp_matches #}
    regexp_matches({{ string_expr }}, {{ pattern }})
{%- endmacro %}

{% macro starrocks__regexp_like(string_expr, pattern) -%}
    {# StarRocks: regexp #}
    {{ string_expr }} regexp {{ starrocks_string_literal(pattern) }}
{%- endmacro %}


{#
    trim_characters: strip any of `characters` (a SQL string literal) from both
    ends of string_expr. StarRocks rejects the standard `trim(both x from y)`
    form, and Trino documents no `trim(y, x)` form.
#}
{% macro trim_characters(string_expr, characters) -%}
    {{ adapter.dispatch('trim_characters', 'open_learning')(string_expr, characters) }}
{%- endmacro %}

{% macro default__trim_characters(string_expr, characters) -%}
    trim(both {{ characters }} from {{ string_expr }})
{%- endmacro %}

{% macro duckdb__trim_characters(string_expr, characters) -%}
    trim({{ string_expr }}, {{ characters }})
{%- endmacro %}

{% macro starrocks__trim_characters(string_expr, characters) -%}
    trim({{ string_expr }}, {{ characters }})
{%- endmacro %}


{#
    mongo_objectid_timestamp: the creation time a Mongo ObjectId encodes in its first
    8 hex characters (Unix seconds), as a timestamp.
#}
{% macro mongo_objectid_timestamp(objectid_expr) -%}
    {{ adapter.dispatch('mongo_objectid_timestamp', 'open_learning')(objectid_expr) }}
{%- endmacro %}

{% macro default__mongo_objectid_timestamp(objectid_expr) -%}
    from_unixtime(from_base(substr({{ objectid_expr }}, 1, 8), 16))
{%- endmacro %}

{% macro duckdb__mongo_objectid_timestamp(objectid_expr) -%}
    to_timestamp(cast('0x' || substr({{ objectid_expr }}, 1, 8) as bigint))
{%- endmacro %}

{% macro starrocks__mongo_objectid_timestamp(objectid_expr) -%}
    cast(from_unixtime(cast(conv(substr({{ objectid_expr }}, 1, 8), 16, 10) as bigint)) as datetime)
{%- endmacro %}


{% macro element_at_array(array_expr, index) -%}
    {{ adapter.dispatch('element_at_array', 'open_learning')(array_expr, index) }}
{%- endmacro %}

{% macro default__element_at_array(array_expr, index) -%}
    {# Trino: element_at with 1-based indexing #}
    element_at({{ array_expr }}, {{ index }})
{%- endmacro %}

{% macro duckdb__element_at_array(array_expr, index) -%}
    {# DuckDB: array subscript with 1-based indexing (list_element also works) #}
    ({{ array_expr }})[{{ index }}]
{%- endmacro %}

{% macro starrocks__element_at_array(array_expr, index) -%}
    {# StarRocks: array subscript with 1-based indexing. A negative subscript is NULL
       on StarRocks, not counted from the end as Trino's element_at does, so a negative
       index is counted back from array_length. Only a literal integer index gets this:
       a negative index passed as SQL (a string or a column) still renders arr[-n]. #}
    {%- if index is number and index < 0 -%}
    {{ array_expr }}[array_length({{ array_expr }}) - {{ -index - 1 }}]
    {%- else -%}
    {{ array_expr }}[{{ index }}]
    {%- endif -%}
{%- endmacro %}


{#
    format_datetime: Format a date/timestamp using a Java-style (Trino) or strftime-style (DuckDB) pattern.
    For cross-db use, map from Java DateTime format (Trino) to strftime format (DuckDB).
    Common mappings: 'yyyyMMdd' -> '%Y%m%d', 'EEEE' -> '%A', 'MMMM' -> '%B'
#}
{% macro format_datetime(datetime_expr, java_format) -%}
    {{ adapter.dispatch('format_datetime', 'open_learning')(datetime_expr, java_format) }}
{%- endmacro %}

{% macro default__format_datetime(datetime_expr, java_format) -%}
    {# Trino: native format_datetime with Java DateTime format #}
    format_datetime({{ datetime_expr }}, '{{ java_format }}')
{%- endmacro %}

{% macro duckdb__format_datetime(datetime_expr, java_format) -%}
    {# DuckDB: strftime with %-style format. Convert common Java patterns. #}
    {% set strftime_format = java_format
        | replace('yyyy', '%Y')
        | replace('MMMM', '%B')
        | replace('MMM', '%b')
        | replace('MM', '%m')
        | replace('dd', '%d')
        | replace('EEEE', '%A')
        | replace('EEE', '%a')
        | replace('HH', '%H')
        | replace('mm', '%M')
        | replace('ss', '%S')
    %}
    strftime({{ datetime_expr }}, '{{ strftime_format }}')
{%- endmacro %}

{% macro starrocks__format_datetime(datetime_expr, java_format) -%}
    {# StarRocks: jodatime_format accepts Java DateTime patterns directly (v3.1+), no conversion needed #}
    jodatime_format({{ datetime_expr }}, '{{ java_format }}')
{%- endmacro %}


{#
    format_fixed_decimal: A number as a string with exactly two decimal places,
    rounded half away from zero, no grouping separators (Trino's format('%.2f', x)).
    StarRocks has no format() for numbers, and DuckDB's printf rounds some half-way
    values down (0.015 to 0.01). Casting to decimal(38, 2) rounds as Trino does on
    StarRocks for decimal and double input, and on DuckDB for decimal input. DuckDB
    rounds a double by its binary value (0.145 to 0.14, where Trino gives 0.15).
#}
{% macro format_fixed_decimal(number_expr) -%}
    {{ adapter.dispatch('format_fixed_decimal', 'open_learning')(number_expr) }}
{%- endmacro %}

{% macro default__format_fixed_decimal(number_expr) -%}
    format('%.2f', {{ number_expr }})
{%- endmacro %}

{% macro duckdb__format_fixed_decimal(number_expr) -%}
    cast(cast({{ number_expr }} as decimal(38, 2)) as varchar)
{%- endmacro %}

{% macro starrocks__format_fixed_decimal(number_expr) -%}
    cast(cast({{ number_expr }} as decimal(38, 2)) as varchar)
{%- endmacro %}


{#
    date_format: Format a date/timestamp using a MySQL-style format string (Trino date_format).
    DuckDB uses strftime with the same %-style format strings.
#}
{% macro date_format(datetime_expr, format_string) -%}
    {{ adapter.dispatch('date_format', 'open_learning')(datetime_expr, format_string) }}
{%- endmacro %}

{% macro default__date_format(datetime_expr, format_string) -%}
    {# Trino: date_format with MySQL-style format string #}
    date_format({{ datetime_expr }}, {{ format_string }})
{%- endmacro %}

{% macro duckdb__date_format(datetime_expr, format_string) -%}
    {# DuckDB: strftime uses same %-style format strings as Trino date_format #}
    strftime({{ datetime_expr }}, {{ format_string }})
{%- endmacro %}

{% macro starrocks__date_format(datetime_expr, format_string) -%}
    {# StarRocks: date_format uses the same MySQL-style format language as Trino date_format #}
    date_format({{ datetime_expr }}, {{ format_string }})
{%- endmacro %}


{#
    day_of_week: ISO day of week (1=Monday, 7=Sunday) consistent with Trino day_of_week().
#}
{% macro day_of_week(date_expr) -%}
    {{ adapter.dispatch('day_of_week', 'open_learning')(date_expr) }}
{%- endmacro %}

{% macro default__day_of_week(date_expr) -%}
    {# Trino: day_of_week returns 1=Mon, 7=Sun #}
    day_of_week({{ date_expr }})
{%- endmacro %}

{% macro duckdb__day_of_week(date_expr) -%}
    {# DuckDB: isodow returns 1=Mon, 7=Sun (same as Trino) #}
    isodow({{ date_expr }})
{%- endmacro %}

{% macro starrocks__day_of_week(date_expr) -%}
    {# StarRocks: dayofweek_iso returns 1=Mon, 7=Sun. Plain dayofweek() is 1=Sun — do not use. #}
    dayofweek_iso({{ date_expr }})
{%- endmacro %}


{#
    iso_week: ISO 8601 week of the year (1-53, weeks start Monday, week 1 holds the
    year's first Thursday), consistent with Trino week().
#}
{% macro iso_week(date_expr) -%}
    {{ adapter.dispatch('iso_week', 'open_learning')(date_expr) }}
{%- endmacro %}

{% macro default__iso_week(date_expr) -%}
    {# Trino and DuckDB: week() is the ISO week #}
    week({{ date_expr }})
{%- endmacro %}

{% macro starrocks__iso_week(date_expr) -%}
    {# StarRocks: week() is MySQL mode 0 (Sunday start, weeks 0-53), so use week_iso #}
    week_iso({{ date_expr }})
{%- endmacro %}


{#
    iso8601_to_date_key: Convert an ISO8601 varchar date/datetime field to an integer YYYYMMDD date key.
    Handles both 'YYYY-MM-DD' (10 chars) and 'YYYY-MM-DDTHH:MM:SS...' (>=19 chars) formats.
    Returns NULL if input is NULL.
    The key is the date as written; a UTC offset is dropped, not applied.
    afact_learner_courserun_progress.needs_attention_since counts from this day.
    test_tfact_discussion_events_date_fk_keeps_the_source_day pins it on DuckDB
    only, so a change to one variant has to be made to all three.
#}
{% macro iso8601_to_date_key(varchar_field) -%}
    {{ return(adapter.dispatch('iso8601_to_date_key', 'open_learning')(varchar_field)) }}
{%- endmacro %}

{% macro default__iso8601_to_date_key(varchar_field) -%}
    {# Trino: date_parse + date_format #}
    CASE
        WHEN {{ varchar_field }} IS NULL THEN NULL
        WHEN LENGTH({{ varchar_field }}) = 10 THEN
            CAST(date_format(date_parse({{ varchar_field }}, '%Y-%m-%d'), '%Y%m%d') AS INTEGER)
        WHEN LENGTH({{ varchar_field }}) >= 19 THEN
            CAST(date_format(date_parse(SUBSTR({{ varchar_field }}, 1, 19), '%Y-%m-%dT%H:%i:%s'), '%Y%m%d') AS INTEGER)
        ELSE NULL
    END
{%- endmacro %}

{% macro duckdb__iso8601_to_date_key(varchar_field) -%}
    {# DuckDB: try_strptime returns NULL on invalid input instead of throwing #}
    CASE
        WHEN {{ varchar_field }} IS NULL THEN NULL
        WHEN LENGTH({{ varchar_field }}) = 10 THEN
            CAST(strftime(try_strptime({{ varchar_field }}, '%Y-%m-%d'), '%Y%m%d') AS INTEGER)
        WHEN LENGTH({{ varchar_field }}) >= 19 THEN
            CAST(strftime(try_strptime(SUBSTR({{ varchar_field }}, 1, 19), '%Y-%m-%dT%H:%M:%S'), '%Y%m%d') AS INTEGER)
        ELSE NULL
    END
{%- endmacro %}

{% macro starrocks__iso8601_to_date_key(varchar_field) -%}
    {# StarRocks: str_to_date returns NULL on parse failure, no try wrapper needed #}
    CASE
        WHEN {{ varchar_field }} IS NULL THEN NULL
        WHEN LENGTH({{ varchar_field }}) = 10 THEN
            CAST(date_format(str_to_date({{ varchar_field }}, '%Y-%m-%d'), '%Y%m%d') AS INT)
        WHEN LENGTH({{ varchar_field }}) >= 19 THEN
            CAST(date_format(str_to_date(SUBSTR({{ varchar_field }}, 1, 10), '%Y-%m-%d'), '%Y%m%d') AS INT)
        ELSE NULL
    END
{%- endmacro %}

{#
    iso8601_to_time_key: Convert an ISO8601 varchar datetime field to an integer HHMM time key.
    Matches the dim_time.time_key format (hour * 100 + minute).
    Handles strings of the form 'YYYY-MM-DDTHH:MM:SS...' (>=16 chars).
    Returns NULL if input is NULL or shorter than 16 characters.
#}
{% macro iso8601_to_time_key(varchar_field) -%}
    {{ return(adapter.dispatch('iso8601_to_time_key', 'open_learning')(varchar_field)) }}
{%- endmacro %}

{% macro default__iso8601_to_time_key(varchar_field) -%}
    {# Trino: substr on ISO 8601 string positions 12-13 (HH) and 15-16 (MM) #}
    CASE
        WHEN {{ varchar_field }} IS NULL THEN NULL
        WHEN LENGTH({{ varchar_field }}) >= 16 THEN
            CAST(SUBSTR({{ varchar_field }}, 12, 2) AS INTEGER) * 100
            + CAST(SUBSTR({{ varchar_field }}, 15, 2) AS INTEGER)
        ELSE NULL
    END
{%- endmacro %}

{% macro duckdb__iso8601_to_time_key(varchar_field) -%}
    {# DuckDB: identical string-based extraction #}
    CASE
        WHEN {{ varchar_field }} IS NULL THEN NULL
        WHEN LENGTH({{ varchar_field }}) >= 16 THEN
            CAST(SUBSTR({{ varchar_field }}, 12, 2) AS INTEGER) * 100
            + CAST(SUBSTR({{ varchar_field }}, 15, 2) AS INTEGER)
        ELSE NULL
    END
{%- endmacro %}

{% macro starrocks__iso8601_to_time_key(varchar_field) -%}
    {# StarRocks: identical string-based extraction. INT * INT is BIGINT on StarRocks, so
       the sum is cast back to Trino's INTEGER. #}
    CASE
        WHEN {{ varchar_field }} IS NULL THEN NULL
        WHEN LENGTH({{ varchar_field }}) >= 16 THEN
            CAST(
                CAST(SUBSTR({{ varchar_field }}, 12, 2) AS INTEGER) * 100
                + CAST(SUBSTR({{ varchar_field }}, 15, 2) AS INTEGER)
                AS INTEGER
            )
        ELSE NULL
    END
{%- endmacro %}


{#
    last_value_ignore_nulls: Cross-db wrapper for last_value with IGNORE NULLS.
    Trino: last_value(expr) IGNORE NULLS OVER (window)
    DuckDB: last_value(expr IGNORE NULLS) OVER (window)
    StarRocks: last_value(expr IGNORE NULLS) OVER (window) (v2.5+)

    Usage (write the OVER clause inline after the macro call):
      {{ last_value_ignore_nulls('my_expr') }} over (partition by ... order by ...)

    NOTE: StarRocks' default window frame is ROWS, while Trino's is RANGE.
    Call sites that rely on the default frame must specify an explicit
    frame (e.g. "rows between unbounded preceding and current row") to get
    matching results across engines.
#}
{% macro last_value_ignore_nulls(expr) -%}
    {{ adapter.dispatch('last_value_ignore_nulls', 'open_learning')(expr) }}
{%- endmacro %}

{% macro default__last_value_ignore_nulls(expr) -%}
    {# Trino: IGNORE NULLS sits after the closing paren, before OVER #}
    last_value({{ expr }}) ignore nulls
{%- endmacro %}

{% macro duckdb__last_value_ignore_nulls(expr) -%}
    {# DuckDB: IGNORE NULLS sits inside the function arguments #}
    last_value({{ expr }} ignore nulls)
{%- endmacro %}

{% macro starrocks__last_value_ignore_nulls(expr) -%}
    {# StarRocks: IGNORE NULLS sits inside the function arguments, like DuckDB (v2.5+) #}
    last_value({{ expr }} ignore nulls)
{%- endmacro %}



{#
    unnest_json_map: Cross-db unnesting of a JSON object into (key, value) rows.
    Trino: UNNEST(cast(expr as map(varchar, json))) AS alias(key_col, val_col)
    DuckDB: subquery using map_keys() / map_values() as parallel array unnests

    Usage (in FROM / CROSS JOIN clause):
      cross join {{ unnest_json_map('json_expr', 't', 'key', 'value') }}

    Parameters:
      json_expr: expression yielding a JSON object to iterate
      alias:     table alias for the result
      key_col:   column name for the map key
      val_col:   column name for the map value
#}
{% macro unnest_json_map(json_expr, alias, key_col, val_col) -%}
    {{ adapter.dispatch('unnest_json_map', 'open_learning')(json_expr, alias, key_col, val_col) }}
{%- endmacro %}

{% macro default__unnest_json_map(json_expr, alias, key_col, val_col) -%}
    {#
        Trino: parse JSON object into map(varchar, json), then serialize each value back to varchar
        using json_format() (cast(json as varchar) is not supported in Trino; use json_format instead).
        Downstream json_query_string calls then receive valid JSON text as varchar.
        try_cast returns NULL for non-JSON input → transform_values(NULL, ...) = NULL → UNNEST = 0 rows.
    #}
    unnest(
        transform_values(
            try_cast({{ json_expr }} as map(varchar, json)),
            (k, v) -> json_format(v)
        )
    ) as {{ alias }}({{ key_col }}, {{ val_col }})
{%- endmacro %}

{% macro duckdb__unnest_json_map(json_expr, alias, key_col, val_col) -%}
    {#
        DuckDB does not support UNNEST on a MAP type directly in a CROSS JOIN.
        Use parallel unnests of map_keys() and map_values() in a subquery.
        Callers are responsible for pre-filtering non-object JSON values (e.g.
        with json_is_object()) before data reaches this cross join, since
        DuckDB may reorder WHERE clauses past the cast in its execution plan.
        DuckDB aligns multiple UNNESTs in the same SELECT positionally.
    #}
    (
        select
            unnest(map_keys(cast({{ json_expr }} as map(varchar, json)))) as {{ key_col }}
            , unnest(map_values(cast({{ json_expr }} as map(varchar, json)))) as {{ val_col }}
    ) as {{ alias }}
{%- endmacro %}

{% macro starrocks__unnest_json_map(json_expr, alias, key_col, val_col) -%}
    {#
        StarRocks: json_each() has FIXED output column names ('key', 'value') that
        cannot be aliased, unlike Trino/DuckDB's UNNEST. Callers must pass
        key_col='key' and val_col='value' literally; this macro renames nothing,
        it only validates the contract and lets the call site re-alias downstream
        (e.g. `select t.value as topic`). The value column is JSON-typed, so
        downstream consumers need to cast it to varchar.
    #}
    {%- if key_col != 'key' or val_col != 'value' -%}
        {{ exceptions.raise_compiler_error(
            "starrocks__unnest_json_map requires key_col='key' and val_col='value' "
            ~ "(StarRocks json_each() output column names are fixed and cannot be "
            ~ "aliased); got key_col='" ~ key_col ~ "', val_col='" ~ val_col ~ "'."
        ) }}
    {%- endif -%}
    lateral json_each(parse_json(cast({{ json_expr }} as varchar))) {{ alias }}
{%- endmacro %}


{#
    json_is_object: Cross-db predicate that returns TRUE when a JSON expression
    is a JSON object (as opposed to a string, array, number, etc.).
    Use in WHERE clauses to pre-filter non-object values before passing to
    unnest_json_map(), which requires a MAP-castable (object) JSON input.

    Parameters:
      json_expr: expression yielding a JSON value to test

    Usage:
      WHERE {{ json_is_object("json_extract(col, '$.field')") }}
#}
{% macro json_is_object(json_expr) -%}
    {{ adapter.dispatch('json_is_object', 'open_learning')(json_expr) }}
{%- endmacro %}

{% macro default__json_is_object(json_expr) -%}
    {# Trino: json_extract returns native json type; use json_format() to serialize to varchar.
       cast(json as varchar) is NOT supported in Trino; json_format() is the correct function. #}
    substr(json_format({{ json_expr }}), 1, 1) = '{'
{%- endmacro %}

{% macro duckdb__json_is_object(json_expr) -%}
    {# DuckDB: json_type() returns 'OBJECT' for JSON objects #}
    json_type({{ json_expr }}) = 'OBJECT'
{%- endmacro %}

{% macro starrocks__json_is_object(json_expr) -%}
    {# StarRocks: no dedicated json_type(); a JSON object's serialized text starts with '{'.
       json_string, not cast(... as varchar): the cast unquotes a JSON string, so a string
       holding JSON text ("{\"file\": \"x\"}") would read as an object, and it gives NULL
       for a JSON null where Trino gives false. #}
    substr(json_string({{ json_expr }}), 1, 1) = '{'
{%- endmacro %}


{#
    unnest_json_array: Cross-db unnesting of a JSON array into individual (json) rows.
    Trino: UNNEST(try_cast(json_parse(expr) as array(json))) AS alias(col)
    DuckDB: UNNEST(try_cast(expr as json[])) AS alias(col)

    Usage (in FROM / CROSS JOIN clause):
      cross join {{ unnest_json_array('col_expr', 't', 'element') }}

    Parameters:
      json_expr: expression (varchar) containing a JSON array string
      alias:     table alias for the result
      col_name:  column name for each array element
#}
{#
    unnest_regexp_matches: one row per match of `pattern` in `string_expr`, holding
    the pattern's first capture group. Trino and DuckDB both spell this
    unnest(regexp_extract_all(s, p, 1)), so it has no per-adapter bodies.
#}
{% macro unnest_regexp_matches(string_expr, pattern, alias, col_name) -%}
    unnest({{ regexp_extract_all(string_expr, pattern, 1) }}) as {{ alias }} ({{ col_name }})
{%- endmacro %}


{% macro unnest_json_array(json_expr, alias, col_name) -%}
    {{ adapter.dispatch('unnest_json_array', 'open_learning')(json_expr, alias, col_name) }}
{%- endmacro %}

{% macro default__unnest_json_array(json_expr, alias, col_name) -%}
    {# UNNEST skips NULL inputs, yielding 0 rows for malformed/non-array input. #}
    unnest({{ try_parse_json_array(json_expr) }}) as {{ alias }} ({{ col_name }})
{%- endmacro %}

{#
    try_parse_json_array: a varchar JSON array string as an array of JSON values, or
    NULL where unnest_json_array would yield no rows. The json_array test uses it to
    report the rows unnest_json_array drops.
#}
{% macro try_parse_json_array(json_expr) -%}
    {{ adapter.dispatch('try_parse_json_array', 'open_learning')(json_expr) }}
{%- endmacro %}

{% macro default__try_parse_json_array(json_expr) -%}
    {#
        Trino: try() wraps json_parse() so malformed JSON returns NULL before try_cast
        sees it (json_parse raises before try_cast can catch). try_cast then converts
        the JSON value to array(json), returning NULL for non-array JSON.
    #}
    try_cast(try(json_parse({{ json_expr }})) as array(json))
{%- endmacro %}

{% macro duckdb__try_parse_json_array(json_expr) -%}
    {# DuckDB: cast the varchar JSON array string directly to json[] (list of json values). #}
    try_cast({{ json_expr }} as json[])
{%- endmacro %}

{% macro starrocks__try_parse_json_array(json_expr) -%}
    {# StarRocks: parse the JSON string, then cast to an array of JSON elements. The cast
       turns a JSON string, object, number or null into [] where Trino's try_cast gives
       NULL, so only an array is cast. parse_json is NULL for malformed input. #}
    case
        when left(json_string(parse_json({{ json_expr }})), 1) = '['
            then cast(parse_json({{ json_expr }}) as array<json>)
    end
{%- endmacro %}

{#
    json_extract_varchar_array: Extract a JSON array field and cast to an array of varchar
    for use with array_join(). Handles the Trino/DuckDB difference in JSON-to-array casting.

    Trino: json_parse(json_query(col, 'lax $.path')) cast to array(varchar)
    DuckDB: json_extract(col, '$.path') cast to varchar[]

    A path holding something other than an array of scalars (a string, an object)
    raises on Trino; with lenient=true it gives NULL instead. StarRocks gives NULL
    either way, and a JSON null gives NULL on every engine.

    Usage:
      {{ array_join(json_extract_varchar_array('metadata', "'$.level'"), ', ') }}
#}
{% macro json_extract_varchar_array(json_col, json_path, lenient=false) -%}
    {{ adapter.dispatch('json_extract_varchar_array', 'open_learning')(json_col, json_path, lenient) }}
{%- endmacro %}

{% macro default__json_extract_varchar_array(json_col, json_path, lenient=false) -%}
    {{ 'try_cast' if lenient else 'cast' }}(json_parse(json_query({{ json_col }}, 'lax {{ json_path | replace("'", "") }}')) as array(varchar))
{%- endmacro %}

{% macro duckdb__json_extract_varchar_array(json_col, json_path, lenient=false) -%}
    {{ 'try_cast' if lenient else 'cast' }}(json_extract({{ json_col }}, {{ json_path }}) as varchar[])
{%- endmacro %}

{% macro starrocks__json_extract_varchar_array(json_col, json_path, lenient=false) -%}
    {# The cast turns a JSON string, object or null into [] where Trino gives NULL,
       which would stop a coalesce onto json_object_key_array, so only an array is
       cast (as in try_parse_json_array). #}
    case
        when left(json_string(json_query(parse_json({{ json_col }}), {{ json_path }})), 1) = '['
            then cast(json_query(parse_json({{ json_col }}), {{ json_path }}) as array<varchar>)
    end
{%- endmacro %}

{#
    json_object_key_array: The keys of the JSON object at a path, sorted, as an array of
    varchar. NULL when the path holds anything other than an object. Sorted because
    Trino's map has no key order.

    Usage:
      coalesce({{ json_extract_varchar_array('data', "'$.level'", lenient=true) }}
               , {{ json_object_key_array('data', "'$.level'") }})
#}
{% macro json_object_key_array(json_col, json_path) -%}
    {{ adapter.dispatch('json_object_key_array', 'open_learning')(json_col, json_path) }}
{%- endmacro %}

{% macro default__json_object_key_array(json_col, json_path) -%}
    array_sort(map_keys(try_cast(json_parse(json_query({{ json_col }}, 'lax {{ json_path | replace("'", "") }}')) as map(varchar, json))))
{%- endmacro %}

{% macro duckdb__json_object_key_array(json_col, json_path) -%}
    case
        when json_type(json_extract({{ json_col }}, {{ json_path }})) = 'OBJECT'
            then array_sort(json_keys(json_extract({{ json_col }}, {{ json_path }})))
    end
{%- endmacro %}

{% macro starrocks__json_object_key_array(json_col, json_path) -%}
    array_sort(cast(json_keys(json_query(parse_json({{ json_col }}), {{ json_path }})) as array<varchar>))
{%- endmacro %}



{% macro is_courserun_current(start_on_timestamp_str, end_on_timestamp_str) -%}
    {{ adapter.dispatch('is_courserun_current', 'open_learning')(start_on_timestamp_str, end_on_timestamp_str) }}
{%- endmacro %}

{% macro default__is_courserun_current(start_on_timestamp_str, end_on_timestamp_str) -%}
   {# Trino: native support #}
    case
        when
            cast(from_iso8601_timestamp({{ start_on_timestamp_str }}) as date) <= current_date
            and (
                {{ end_on_timestamp_str }} is null
                or cast(from_iso8601_timestamp({{ end_on_timestamp_str }}) as date) >= current_date
            )
        then true
        else false
    end
{%- endmacro %}

{% macro duckdb__is_courserun_current(start_on_timestamp_str, end_on_timestamp_str) -%}
    case
        when
            cast({{ start_on_timestamp_str }} as date) <= current_date
            and (
                {{ end_on_timestamp_str }} is null
                or cast({{ end_on_timestamp_str }} as date) >= current_date
            )
        then true
        else false
    end
{%- endmacro %}

{% macro starrocks__is_courserun_current(start_on_timestamp_str, end_on_timestamp_str) -%}
    {# StarRocks: str_to_date returns NULL on parse failure, no try wrapper needed #}
    case
        when
            str_to_date(substr({{ start_on_timestamp_str }}, 1, 10), '%Y-%m-%d') <= current_date
            and (
                {{ end_on_timestamp_str }} is null
                or str_to_date(substr({{ end_on_timestamp_str }}, 1, 10), '%Y-%m-%d') >= current_date
            )
        then true
        else false
    end
{%- endmacro %}


{% macro null_double_array() -%}
    {{ adapter.dispatch('null_double_array', 'open_learning')() }}
{%- endmacro %}

{% macro default__null_double_array() -%}cast(null as array(double)){%- endmacro %}

{% macro duckdb__null_double_array() -%}cast(null as double[]){%- endmacro %}

{% macro starrocks__null_double_array() -%}cast(null as array<double>){%- endmacro %}

{# A null array of decimal(precision, scale), e.g. prices a run does not have. #}
{% macro null_decimal_array(precision, scale) -%}
    {{ adapter.dispatch('null_decimal_array', 'open_learning')(precision, scale) }}
{%- endmacro %}

{% macro default__null_decimal_array(precision, scale) -%}cast(null as array(decimal({{ precision }}, {{ scale }}))){%- endmacro %}

{% macro duckdb__null_decimal_array(precision, scale) -%}cast(null as decimal({{ precision }}, {{ scale }})[]){%- endmacro %}

{% macro starrocks__null_decimal_array(precision, scale) -%}cast(null as array<decimal({{ precision }}, {{ scale }})>){%- endmacro %}

{# Trino's array(double) syntax is rejected by DuckDB's parser (double[] there) --
   same per-adapter split as null_double_array, for casting a real column instead
   of a literal null. #}
{% macro cast_double_array(column_name) -%}
    {{ adapter.dispatch('cast_double_array', 'open_learning')(column_name) }}
{%- endmacro %}

{% macro default__cast_double_array(column_name) -%}cast({{ column_name }} as array(double)){%- endmacro %}

{% macro duckdb__cast_double_array(column_name) -%}cast({{ column_name }} as double[]){%- endmacro %}

{% macro starrocks__cast_double_array(column_name) -%}cast({{ column_name }} as array<double>){%- endmacro %}

{% macro null_varchar_array() -%}
    {{ adapter.dispatch('null_varchar_array', 'open_learning')() }}
{%- endmacro %}

{% macro default__null_varchar_array() -%}cast(null as array(varchar)){%- endmacro %}

{% macro duckdb__null_varchar_array() -%}cast(null as varchar[]){%- endmacro %}

{% macro starrocks__null_varchar_array() -%}cast(null as array<varchar>){%- endmacro %}


{% macro empty_varchar_array() -%}
    {{ adapter.dispatch('empty_varchar_array', 'open_learning')() }}
{%- endmacro %}

{% macro default__empty_varchar_array() -%}cast(array[] as array(varchar)){%- endmacro %}

{% macro duckdb__empty_varchar_array() -%}cast([] as varchar[]){%- endmacro %}

{% macro starrocks__empty_varchar_array() -%}cast([] as array<varchar>){%- endmacro %}


{#
    array_of: an array of the given SQL expressions. StarRocks has no array[...]
    constructor, only the bare bracket form.
#}
{% macro array_of(elements) -%}
    {{ adapter.dispatch('array_of', 'open_learning')(elements) }}
{%- endmacro %}

{% macro default__array_of(elements) -%}
    array[{{ elements | join(', ') }}]
{%- endmacro %}

{% macro starrocks__array_of(elements) -%}
    [{{ elements | join(', ') }}]
{%- endmacro %}


{#
    array_concat: the elements of the first array, then those of the second.
#}
{% macro array_concat(first, second) -%}
    {{ adapter.dispatch('array_concat', 'open_learning')(first, second) }}
{%- endmacro %}

{% macro default__array_concat(first, second) -%}
    concat({{ first }}, {{ second }})
{%- endmacro %}

{% macro duckdb__array_concat(first, second) -%}
    list_concat({{ first }}, {{ second }})
{%- endmacro %}

{% macro starrocks__array_concat(first, second) -%}
    array_concat({{ first }}, {{ second }})
{%- endmacro %}


{% macro array_length(array_expr) -%}
    {{ adapter.dispatch('array_length', 'open_learning')(array_expr) }}
{%- endmacro %}

{% macro default__array_length(array_expr) -%}
    cardinality({{ array_expr }})
{%- endmacro %}

{% macro duckdb__array_length(array_expr) -%}
    {# DuckDB's cardinality() only accepts maps #}
    len({{ array_expr }})
{%- endmacro %}

{% macro starrocks__array_length(array_expr) -%}
    array_length({{ array_expr }})
{%- endmacro %}


{#
    null_if_empty_array: the array, or null when it has no elements. Replaces
    Trino's nullif(x, array[]), which StarRocks cannot parse, for an array of any
    element type.
#}
{% macro null_if_empty_array(array_expr) -%}
    case when {{ array_length(array_expr) }} = 0 then null else {{ array_expr }} end
{%- endmacro %}


{#
    is_distinct_from: null-safe inequality. StarRocks has no IS DISTINCT FROM (a
    syntax error on 4.1.7); its null-safe equality is <=>.
#}
{% macro is_distinct_from(left, right) -%}
    {{ adapter.dispatch('is_distinct_from', 'open_learning')(left, right) }}
{%- endmacro %}

{% macro default__is_distinct_from(left, right) -%}
    {{ left }} is distinct from {{ right }}
{%- endmacro %}

{% macro starrocks__is_distinct_from(left, right) -%}
    not ({{ left }} <=> {{ right }})
{%- endmacro %}


{#
    session_variables_hint: StarRocks session variables for one query, as a
    /*+ SET_VAR(...) */ hint. Call it on its own line right after the outermost
    SELECT keyword; it applies to the whole statement, including a CTAS or INSERT
    that wraps the query (checked on 4.1.7). Renders nothing on other engines.
    `ol-dbt validate` renders a macro call as a placeholder token, and only drops one
    that sits alone on its line; next to a column it reads as that column's alias.
#}
{% macro session_variables_hint(variables) -%}
    {{ adapter.dispatch('session_variables_hint', 'open_learning')(variables) }}
{%- endmacro %}

{% macro default__session_variables_hint(variables) -%}
{%- endmacro %}

{% macro starrocks__session_variables_hint(variables) -%}
    {%- if variables -%}
        /*+ SET_VAR(
        {%- for name, value in variables | dictsort -%}
            {{ name }}=
            {%- if value is boolean -%}{{ value | string | lower }}
            {%- elif value is number -%}{{ value }}
            {%- else -%}'{{ value }}'
            {%- endif -%}
            {{ ", " if not loop.last }}
        {%- endfor -%}
        ) */
    {%- endif -%}
{%- endmacro %}


{#
    array_filter_nonempty: drop NULL and empty-string elements from a varchar array,
    keeping the order of the rest.
#}
{% macro array_filter_nonempty(array_expr) -%}
    {{ adapter.dispatch('array_filter_nonempty', 'open_learning')(array_expr) }}
{%- endmacro %}

{% macro default__array_filter_nonempty(array_expr) -%}
    filter({{ array_expr }}, x -> x is not null and x != '')
{%- endmacro %}

{% macro duckdb__array_filter_nonempty(array_expr) -%}
    list_filter({{ array_expr }}, lambda x: x is not null and x != '')
{%- endmacro %}

{% macro starrocks__array_filter_nonempty(array_expr) -%}
    array_filter({{ array_expr }}, x -> x is not null and x != '')
{%- endmacro %}


{#
    unnest_sequence: one row per integer 1..length_expr, for walking several arrays
    in step with element_at_array(). length_expr must be >= 1: Trino's
    sequence(1, 0) counts down rather than returning an empty array.
#}
{% macro unnest_sequence(length_expr, alias, col_name) -%}
    {{ adapter.dispatch('unnest_sequence', 'open_learning')(length_expr, alias, col_name) }}
{%- endmacro %}

{% macro default__unnest_sequence(length_expr, alias, col_name) -%}
    unnest(sequence(1, {{ length_expr }})) as {{ alias }} ({{ col_name }})
{%- endmacro %}

{% macro duckdb__unnest_sequence(length_expr, alias, col_name) -%}
    unnest(generate_series(1, {{ length_expr }})) as {{ alias }} ({{ col_name }})
{%- endmacro %}

{% macro starrocks__unnest_sequence(length_expr, alias, col_name) -%}
    {# array_generate needs its step spelled out when the bound is a column. Its element
       type follows the bounds (TINYINT for literals, INT for array_length), so the bounds
       are BIGINT to match Trino's sequence(). #}
    unnest(array_generate(cast(1 as bigint), cast({{ length_expr }} as bigint), 1)) as {{ alias }} ({{ col_name }})
{%- endmacro %}


{#
    month_series: a SELECT returning one DATE column, col_name, for start_date and every
    month after it up to end_date inclusive. start_date must be the first of a month and
    no later than end_date, both DATE expressions. StarRocks has no sequence() over dates,
    so it adds 0..months_diff months to start_date. months_diff counts whole months, which
    matches Trino's sequence only from a first-of-month start: from the 31st, Trino clamps
    to the end of a shorter month and months_diff drops it.
#}
{% macro month_series(start_date, end_date, col_name) -%}
    {{ adapter.dispatch('month_series', 'open_learning')(start_date, end_date, col_name) }}
{%- endmacro %}

{% macro default__month_series(start_date, end_date, col_name) -%}
    select {{ col_name }}
    from unnest(sequence({{ start_date }}, {{ end_date }}, interval '1' month)) as t ({{ col_name }})
{%- endmacro %}

{% macro duckdb__month_series(start_date, end_date, col_name) -%}
    select cast(unnest(generate_series({{ start_date }}, {{ end_date }}, interval 1 month)) as date) as {{ col_name }}
{%- endmacro %}

{% macro starrocks__month_series(start_date, end_date, col_name) -%}
    select cast(months_add({{ start_date }}, month_offset) as date) as {{ col_name }}
    from table(generate_series(0, months_diff({{ end_date }}, {{ start_date }}))) as t (month_offset)
{%- endmacro %}


{#
    try_cast: `expr` as `type`, or NULL where the value does not convert. StarRocks
    has no try_cast; its cast already returns NULL for a string that does not convert.
#}
{% macro try_cast(expr, type) -%}
    {{ adapter.dispatch('try_cast', 'open_learning')(expr, type) }}
{%- endmacro %}

{% macro default__try_cast(expr, type) -%}
    try_cast({{ expr }} as {{ type }})
{%- endmacro %}

{% macro starrocks__try_cast(expr, type) -%}
    cast({{ expr }} as {{ type }})
{%- endmacro %}


{#
    try_or_null: `expr`, or NULL where evaluating it raises. StarRocks has no try();
    only wrap expressions whose StarRocks form already returns NULL on bad input
    (date_parse with strict=false, which is a bare str_to_date there).
#}
{% macro try_or_null(expr) -%}
    {{ adapter.dispatch('try_or_null', 'open_learning')(expr) }}
{%- endmacro %}

{% macro default__try_or_null(expr) -%}
    try({{ expr }})
{%- endmacro %}

{% macro starrocks__try_or_null(expr) -%}
    {{ expr }}
{%- endmacro %}


{#
    codepoint_char: the one-character string for a code point, e.g. 10 -> a newline.
    StarRocks has char() and no chr().
#}
{% macro codepoint_char(codepoint) -%}
    {{ adapter.dispatch('codepoint_char', 'open_learning')(codepoint) }}
{%- endmacro %}

{% macro default__codepoint_char(codepoint) -%}
    chr({{ codepoint }})
{%- endmacro %}

{% macro starrocks__codepoint_char(codepoint) -%}
    char({{ codepoint }})
{%- endmacro %}


{#
    regexp_replace_all: replace every match. DuckDB's regexp_replace replaces only the
    first match unless given the 'g' option; Trino's always replaces all.

    A lazy repeat (`.*?`) fails the compile. StarRocks' regexp_replace always takes the
    longest match, so it reads `.*?` as `.*` and drops everything up to the last end.
    Cut a span with html_spans_removed or html_span_set_removed. For the same reason an
    alternation takes its longest branch there, not its first. A pattern that starts
    with ^ or ends with $ replaces only its first match there.
#}
{% macro regexp_replace_all(subject, pattern, replacement) -%}
    {#- without its escapes and classes, where a "?" after a repeat character is no repeat -#}
    {%- set repeats = modules.re.sub('\\\\x[{][^}]*[}]|\\\\.|\\[(\\\\.|[^\\]\\\\])*\\]', 'x', pattern) -%}
    {%- if modules.re.search('[*+?}][?]', repeats) -%}
        {{ exceptions.raise_compiler_error(
            "regexp_replace_all: " ~ pattern ~ " has a lazy repeat, which StarRocks reads as greedy. "
            ~ "Use html_spans_removed, or a class that cannot match past the end."
        ) }}
    {%- endif -%}
    {{ adapter.dispatch('regexp_replace_all', 'open_learning')(subject, pattern, replacement) }}
{%- endmacro %}

{% macro regexp_split(subject, pattern) -%}
    {{ adapter.dispatch('regexp_split', 'open_learning')(subject, pattern) }}
{%- endmacro %}

{% macro default__regexp_split(subject, pattern) -%}
    regexp_split({{ subject }}, {{ pattern }})
{%- endmacro %}

{% macro duckdb__regexp_split(subject, pattern) -%}
    string_split_regex({{ subject }}, {{ pattern }})
{%- endmacro %}

{% macro starrocks__regexp_split(subject, pattern) -%}
    regexp_split({{ subject }}, {{ starrocks_string_literal(pattern) }})
{%- endmacro %}


{% macro default__regexp_replace_all(subject, pattern, replacement) -%}
    regexp_replace({{ subject }}, {{ pattern }}, {{ replacement }})
{%- endmacro %}

{% macro duckdb__regexp_replace_all(subject, pattern, replacement) -%}
    regexp_replace({{ subject }}, {{ pattern }}, {{ replacement }}, 'g')
{%- endmacro %}

{% macro starrocks__regexp_replace_all(subject, pattern, replacement) -%}
    regexp_replace({{ subject }}, {{ starrocks_string_literal(pattern) }}, {{ replacement }})
{%- endmacro %}


{#
    strip_whitespace: `string_expr` without its leading and trailing whitespace of any
    kind (Trino's trim() removes only spaces). Two passes, because StarRocks 4.1.6
    applies only the first branch of '^\s+|\s+$'.
#}
{% macro strip_whitespace(string_expr) -%}
    {{ regexp_replace_all(regexp_replace_all(string_expr, "'^\\s+'", "''"), "'\\s+$'", "''") }}
{%- endmacro %}


{#
    python_strip: `string_expr` without the leading and trailing characters Python's
    str.strip() removes, the ones str.isspace() is true for. \s matches only ASCII
    whitespace on Trino and leaves out \v on DuckDB, so the set is spelled out.
#}
{% macro python_strip(string_expr) -%}
    {%- set space = "[\\x{9}-\\x{d}\\x{1c}-\\x{20}\\x{85}\\x{a0}\\x{1680}\\x{2000}-\\x{200a}"
        ~ "\\x{2028}\\x{2029}\\x{202f}\\x{205f}\\x{3000}]+" -%}
    {{ regexp_replace_all(regexp_replace_all(string_expr, "'^" ~ space ~ "'", "''"), "'" ~ space ~ "$'", "''") }}
{%- endmacro %}


{#
    nfkd_normalize: `string_expr` in Unicode normalization form NFKD. DuckDB has no
    NFKD: strip_accents removes accents but leaves a compatibility character (ﬁ, ½)
    that NFKD decomposes. StarRocks has neither and returns the string as is.
#}
{% macro nfkd_normalize(string_expr) -%}
    {{ adapter.dispatch('nfkd_normalize', 'open_learning')(string_expr) }}
{%- endmacro %}

{% macro default__nfkd_normalize(string_expr) -%}
    normalize({{ string_expr }}, NFKD)
{%- endmacro %}

{% macro duckdb__nfkd_normalize(string_expr) -%}
    strip_accents({{ string_expr }})
{%- endmacro %}

{% macro starrocks__nfkd_normalize(string_expr) -%}
    {{ string_expr }}
{%- endmacro %}


{#
    starrocks_string_literal: a quoted SQL literal written for Trino or DuckDB, as
    StarRocks reads it. StarRocks treats a backslash in a string literal as an escape
    character, so '\d' reaches its regex engine as 'd'. Every starrocks__ macro that
    takes a pattern passes it through here.
#}
{% macro starrocks_string_literal(literal) -%}
    {{ literal | replace('\\', '\\\\') }}
{%- endmacro %}

{#
    dbt's escape_single_quotes on StarRocks. dbt builds unit-test fixture and expected
    values with string_literal(escape_single_quotes(value)), and the default only doubles
    quotes, so a fixture value with a backslash lost it on StarRocks (an expected
    '<p>One \"quoted\"</p>' came back as '<p>One "quoted"</p>'). Root-project macros take
    precedence over dbt's own in the dbt dispatch namespace.
#}
{% macro starrocks__escape_single_quotes(expression) -%}
    {{ expression | replace('\\', '\\\\') | replace("'", "''") }}
{%- endmacro %}


{#
    regexp_extract_all: every match of `pattern` in `subject` (or of its capture group
    `group`), as an array of varchar.
#}
{% macro regexp_extract_all(subject, pattern, group=none) -%}
    {{ adapter.dispatch('regexp_extract_all', 'open_learning')(subject, pattern, group) }}
{%- endmacro %}

{% macro default__regexp_extract_all(subject, pattern, group=none) -%}
    regexp_extract_all({{ subject }}, {{ pattern }}{% if group is not none %}, {{ group }}{% endif %})
{%- endmacro %}

{% macro starrocks__regexp_extract_all(subject, pattern, group=none) -%}
    regexp_extract_all({{ subject }}, {{ starrocks_string_literal(pattern) }}, {{ group if group is not none else 0 }})
{%- endmacro %}


{#
    local_date_to_timestamptz: midnight of a YYYY-MM-DD date string in `time_zone`, as a
    zone-aware timestamp. Compare it with current_timestamp and render it with
    format_timestamp_as_iso8601 on either engine.
#}
{% macro local_date_to_timestamptz(date_expr, time_zone) -%}
    {{ adapter.dispatch('local_date_to_timestamptz', 'open_learning')(date_expr, time_zone) }}
{%- endmacro %}

{% macro default__local_date_to_timestamptz(date_expr, time_zone) -%}
    with_timezone(cast(cast({{ date_expr }} as date) as timestamp), '{{ time_zone }}')
{%- endmacro %}

{% macro duckdb__local_date_to_timestamptz(date_expr, time_zone) -%}
    timezone('{{ time_zone }}', cast(cast({{ date_expr }} as date) as timestamp))
{%- endmacro %}

{#
    StarRocks has no zone-aware type. An instant is a DATETIME holding UTC wall-clock time.
    Its cast and convert_tz return NULL for a string they cannot read and for an unknown
    zone, where Trino raises, so starrocks_strict_convert_tz raises there instead.
#}
{% macro starrocks__local_date_to_timestamptz(date_expr, time_zone) -%}
    {{ starrocks_strict_convert_tz('cast(cast({} as date) as datetime)', date_expr, "'" ~ time_zone ~ "'") }}
{%- endmacro %}

{#
    starrocks_strict_convert_tz: `input_expr` read as a DATETIME by the `to_datetime`
    template ("{}" stands for the input) and moved from `zone_expr` to UTC. Fails the
    query where the input cannot be read, or where a non-NULL input has an unknown zone.
    A NULL input or zone is NULL, as on Trino, which does not check the zone of a NULL
    timestamp. The lambda binds the input so it is rendered once: StarRocks rejects a
    query whose expression tree passes 10,000 nodes, and the MIT PE event times reach
    it when their local time is rendered three times.
#}
{% macro starrocks_strict_convert_tz(to_datetime, input_expr, zone_expr) -%}
    array_map(
        (local_value, local_zone) -> if(
            assert_true(
                local_value is null
                or convert_tz({{ to_datetime.format('local_value') }}, coalesce(local_zone, 'UTC'), 'UTC') is not null
                , 'unreadable local timestamp or unknown time zone'
            )
            , convert_tz({{ to_datetime.format('local_value') }}, local_zone, 'UTC')
            , null
        )
        , [{{ input_expr }}]
        , [{{ zone_expr }}]
    )[1]
{%- endmacro %}


{#
    timestamptz_at_utc: the same instant with its zone set to UTC, so that
    format_timestamp_as_iso8601 renders it with a Z on Trino too (Trino's to_iso8601
    keeps the value's zone). DuckDB's formatter already normalizes to UTC.
#}
{% macro timestamptz_at_utc(timestamp_expr) -%}
    {{ adapter.dispatch('timestamptz_at_utc', 'open_learning')(timestamp_expr) }}
{%- endmacro %}

{% macro default__timestamptz_at_utc(timestamp_expr) -%}
    at_timezone({{ timestamp_expr }}, 'UTC')
{%- endmacro %}

{% macro duckdb__timestamptz_at_utc(timestamp_expr) -%}
    {{ timestamp_expr }}
{%- endmacro %}

{% macro starrocks__timestamptz_at_utc(timestamp_expr) -%}
    {{ timestamp_expr }}
{%- endmacro %}


{#
    timestamptz_to_local_date: the calendar date of an instant in the zone that
    `zone_expr` evaluates to.
#}
{% macro timestamptz_to_local_date(timestamp_expr, zone_expr) -%}
    {{ adapter.dispatch('timestamptz_to_local_date', 'open_learning')(timestamp_expr, zone_expr) }}
{%- endmacro %}

{% macro default__timestamptz_to_local_date(timestamp_expr, zone_expr) -%}
    cast(at_timezone({{ timestamp_expr }}, {{ zone_expr }}) as date)
{%- endmacro %}

{% macro duckdb__timestamptz_to_local_date(timestamp_expr, zone_expr) -%}
    cast(timezone({{ zone_expr }}, {{ timestamp_expr }}) as date)
{%- endmacro %}

{% macro starrocks__timestamptz_to_local_date(timestamp_expr, zone_expr) -%}
    cast(convert_tz({{ timestamp_expr }}, 'UTC', {{ zone_expr }}) as date)
{%- endmacro %}


{#
    local_timestamp_to_timestamptz: a wall-clock timestamp read in the zone that
    `zone_expr` evaluates to, as a zone-aware timestamp. Unlike
    local_date_to_timestamptz the zone is a SQL expression, so it can vary by row.
    `precision` sets Trino's fractional digits (its plain timestamp keeps 3);
    DuckDB and StarRocks always keep microseconds.
#}
{% macro local_timestamp_to_timestamptz(timestamp_expr, zone_expr, precision=none) -%}
    {{ adapter.dispatch('local_timestamp_to_timestamptz', 'open_learning')(timestamp_expr, zone_expr, precision) }}
{%- endmacro %}

{% macro default__local_timestamp_to_timestamptz(timestamp_expr, zone_expr, precision=none) -%}
    with_timezone(cast({{ timestamp_expr }} as timestamp{{ '(%d)' % precision if precision is not none }}), {{ zone_expr }})
{%- endmacro %}

{% macro duckdb__local_timestamp_to_timestamptz(timestamp_expr, zone_expr, precision=none) -%}
    timezone({{ zone_expr }}, cast({{ timestamp_expr }} as timestamp))
{%- endmacro %}

{% macro starrocks__local_timestamp_to_timestamptz(timestamp_expr, zone_expr, precision=none) -%}
    {{ starrocks_strict_convert_tz('cast({} as datetime)', timestamp_expr, zone_expr) }}
{%- endmacro %}


{#
    null_timestamptz / current_timestamptz: a NULL and the current instant, of the
    type the *_to_timestamptz macros return, so they union and compare with those
    values on every engine. StarRocks' current_timestamp is session-local wall-clock
    time, which is not comparable with its UTC DATETIME instants.
#}
{% macro null_timestamptz() -%}
    {{ adapter.dispatch('null_timestamptz', 'open_learning')() }}
{%- endmacro %}

{% macro default__null_timestamptz() -%}cast(null as timestamp with time zone){%- endmacro %}

{% macro starrocks__null_timestamptz() -%}cast(null as datetime){%- endmacro %}

{#
    cast_to_timestamptz: a zone-less timestamp read as UTC, as the type the
    *_to_timestamptz macros return. StarRocks has no zoned type and keeps UTC
    instants as DATETIME.
#}
{% macro cast_to_timestamptz(timestamp_expr) -%}
    {{ adapter.dispatch('cast_to_timestamptz', 'open_learning')(timestamp_expr) }}
{%- endmacro %}

{% macro default__cast_to_timestamptz(timestamp_expr) -%}
    cast({{ timestamp_expr }} as timestamp(6) with time zone)
{%- endmacro %}

{% macro duckdb__cast_to_timestamptz(timestamp_expr) -%}
    cast({{ timestamp_expr }} as timestamptz)
{%- endmacro %}

{% macro starrocks__cast_to_timestamptz(timestamp_expr) -%}
    cast({{ timestamp_expr }} as datetime)
{%- endmacro %}

{#
    null_timestamp: a NULL of the engine's zone-less timestamp type. StarRocks has
    no `timestamp` type. A macro for the whole expression rather than
    `cast(null as {{ dbt.type_timestamp() }})`, which ol-dbt validate's raw-SQL
    parse cannot read.
#}
{% macro null_timestamp() -%}
    {{ adapter.dispatch('null_timestamp', 'open_learning')() }}
{%- endmacro %}

{% macro default__null_timestamp() -%}cast(null as timestamp){%- endmacro %}

{% macro starrocks__null_timestamp() -%}cast(null as datetime){%- endmacro %}

{% macro current_timestamptz() -%}
    {{ adapter.dispatch('current_timestamptz', 'open_learning')() }}
{%- endmacro %}

{% macro default__current_timestamptz() -%}current_timestamp{%- endmacro %}

{% macro starrocks__current_timestamptz() -%}utc_timestamp(){%- endmacro %}


{#
    md5_hex: lowercase hex MD5 of a string's UTF-8 bytes, as Python's
    hashlib.md5(s.encode()).hexdigest() gives it.
#}
{% macro md5_hex(string_expr) -%}
    {{ adapter.dispatch('md5_hex', 'open_learning')(string_expr) }}
{%- endmacro %}

{% macro default__md5_hex(string_expr) -%}
    lower(to_hex(md5(to_utf8({{ string_expr }}))))
{%- endmacro %}

{% macro duckdb__md5_hex(string_expr) -%}
    md5({{ string_expr }})
{%- endmacro %}

{% macro starrocks__md5_hex(string_expr) -%}
    md5({{ string_expr }})
{%- endmacro %}


{#
    title_case: Python's str.title(). A letter is upper-cased when it starts the
    string or follows a non-letter, and lower-cased otherwise, so digits and
    punctuation start a new word too: "l3.1x intro" -> "L3.1X Intro". Built
    character by character because neither engine has a case-changing regex
    replacement that the other shares.
#}
{% macro title_case(string_expr) -%}
    {{ adapter.dispatch('title_case', 'open_learning')(string_expr) }}
{%- endmacro %}

{% macro default__title_case(string_expr) -%}
    case when {{ string_expr }} = '' then '' else array_join(
        transform(
            sequence(1, length({{ string_expr }}))
            , i -> case
                when i = 1 or not regexp_like(substr({{ string_expr }}, i - 1, 1), '\p{L}')
                    then upper(substr({{ string_expr }}, i, 1))
                else lower(substr({{ string_expr }}, i, 1))
            end
        )
        , ''
    ) end
{%- endmacro %}

{% macro duckdb__title_case(string_expr) -%}
    case when {{ string_expr }} = '' then '' else array_to_string(
        list_transform(
            range(1, length({{ string_expr }}) + 1)
            , lambda i: case
                when i = 1 or not regexp_matches(substr({{ string_expr }}, i - 1, 1), '\p{L}')
                    then upper(substr({{ string_expr }}, i, 1))
                else lower(substr({{ string_expr }}, i, 1))
            end
        )
        , ''
    ) end
{%- endmacro %}

{# StarRocks' length() counts bytes; substr() counts characters, as char_length() does. #}
{% macro starrocks__title_case(string_expr) -%}
    case when {{ string_expr }} = '' then '' else array_join(
        array_map(
            i -> case
                when i = 1 or not (substr({{ string_expr }}, i - 1, 1) regexp '\\p{L}')
                    then upper(substr({{ string_expr }}, i, 1))
                else lower(substr({{ string_expr }}, i, 1))
            end
            , array_generate(1, char_length({{ string_expr }}))
        )
        , ''
    ) end
{%- endmacro %}


{#
    html_unescape: decode the HTML entities upstream feeds put in plain-text fields.
    Covers the entities the MIT PE feed has been seen to use, not every entity Python's
    html.unescape knows; tests/assert_mitpe_text_has_no_html_entities.sql warns on any
    other. &amp; goes last so an escaped entity (&amp;lt;) decodes once.
#}
{% macro html_unescape(string_expr) -%}
    replace(replace(replace(replace(replace(replace(replace(
        {{ string_expr }}
        , '&#039;', ''''), '&#39;', ''''), '&apos;', ''''), '&quot;', '"'), '&lt;', '<')
        , '&gt;', '>'), '&amp;', '&')
{%- endmacro %}


{#
    text_to_html: plain text as HTML for a Superset cell with allow_render_html. Escapes
    &, < and > so text such as "x < 5" stays literal, then turns newlines into <br>.
    &amp; goes first so the & of &lt; is not escaped twice.
#}
{% macro text_to_html(string_expr) -%}
    replace(replace(replace(replace(
        {{ string_expr }}
        , '&', '&amp;'), '<', '&lt;'), '>', '&gt;'), {{ codepoint_char(10) }}, '<br>')
{%- endmacro %}


{#
    json_array_field_values: the values of `field` in each object of a JSON array
    string, as an array of `element_type`. '[{"name": "a"}, {"name": "b"}]' -> ['a', 'b'].
#}
{% macro json_array_field_values(json_col, field, element_type='varchar') -%}
    {{ json_path_values(json_col, '$[*].' ~ field, element_type) }}
{%- endmacro %}


{#
    json_array_string: the JSON array at `json_path` inside a JSON value, as a varchar
    JSON string, so it can be passed to unnest_json_array.
#}
{% macro json_array_string(json_col, json_path) -%}
    {{ adapter.dispatch('json_array_string', 'open_learning')(json_col, json_path) }}
{%- endmacro %}

{% macro default__json_array_string(json_col, json_path) -%}
    json_format(json_extract({{ json_col }}, {{ json_path }}))
{%- endmacro %}

{% macro duckdb__json_array_string(json_col, json_path) -%}
    cast(json_extract({{ json_col }}, {{ json_path }}) as varchar)
{%- endmacro %}

{% macro starrocks__json_array_string(json_col, json_path) -%}
    {# json_col may be a varchar or a JSON value (an unnest_json_array element). cast(... as
       json) parses a varchar and leaves a JSON value as it is; going through varchar would
       unquote a JSON string element and parse its text again. Callers test for a JSON
       string's quotes, which json_to_varchar keeps. StarRocks sorts object keys here where
       Trino does only for a JSON value, not a varchar. #}
    {{ starrocks__json_to_varchar(
        "json_query(cast(" ~ json_col ~ " as json), " ~ json_path ~ ")"
    ) }}
{%- endmacro %}


{#
    json_path_values: every value a JSON path matches, as an array of `element_type`.
    Write the array step explicitly ('$[*].value', '$.instructors[*].name'): Trino's lax
    mode would unwrap the array without it, DuckDB's wildcard would not. No match gives
    NULL (Trino's json_query is NULL ON EMPTY), as does a NULL input.

    Usage:
      {{ json_path_values('contents', '$[*].value', 'integer') }}
#}
{% macro json_path_values(json_col, json_path, element_type='varchar') -%}
    {{ adapter.dispatch('json_path_values', 'open_learning')(json_col, json_path, element_type) }}
{%- endmacro %}

{% macro default__json_path_values(json_col, json_path, element_type) -%}
    cast(json_parse(json_query({{ json_col }}, 'lax {{ json_path }}' with array wrapper)) as array({{ element_type }}))
{%- endmacro %}

{% macro duckdb__json_path_values(json_col, json_path, element_type) -%}
    {# json_valid: Trino's json_query gives NULL for malformed JSON, json_extract_string raises #}
    case
        when json_valid({{ json_col }})
            then nullif(cast(json_extract_string({{ json_col }}, '{{ json_path }}') as {{ element_type }}[]), [])
    end
{%- endmacro %}

{% macro starrocks__json_path_values(json_col, json_path, element_type) -%}
    {# A wildcard path that matches nothing gives [] here, not NULL #}
    {{ null_if_empty_array(
        "cast(json_query(parse_json(" ~ json_col ~ "), '" ~ json_path ~ "') as array<" ~ element_type ~ ">)"
    ) }}
{%- endmacro %}


{#
    json_extract_json_array: the JSON array at `json_path` of a JSON string, as an
    array of JSON values to unnest. Raises on malformed JSON and where the path holds
    something other than an array; use unnest_json_array for input that may be either.

    Usage (select it as a column, then unnest that column in a later CTE, since the
    StarRocks unnest_with_ordinality names its array twice):
      , {{ json_extract_json_array('chat_json', "'$.chat_history'") }} as chat_history
      ...
      cross join {{ unnest_with_ordinality('tutorbot_history.chat_history', 't', 'element', 'idx') }}
#}
{% macro json_extract_json_array(json_col, json_path) -%}
    {{ adapter.dispatch('json_extract_json_array', 'open_learning')(json_col, json_path) }}
{%- endmacro %}

{% macro default__json_extract_json_array(json_col, json_path) -%}
    cast(json_extract(json_parse({{ json_col }}), {{ json_path }}) as array(json))
{%- endmacro %}

{% macro duckdb__json_extract_json_array(json_col, json_path) -%}
    cast(json_extract(cast({{ json_col }} as json), {{ json_path }}) as json[])
{%- endmacro %}

{% macro starrocks__json_extract_json_array(json_col, json_path) -%}
    cast(json_query(parse_json({{ json_col }}), {{ json_path }}) as array<json>)
{%- endmacro %}


{#
    json_strict_value: the scalar at `json_path` of a JSON string, as `data_type`.
    Unlike json_extract_scalar and json_query_string it raises on malformed JSON, and on
    Trino where the path holds a list or an object, so bad input fails the build.
    StarRocks has no raising parse and returns NULL there.

    Usage:
      {{ json_strict_value('message', "'$.job.durationInMs'", 'decimal(38, 4)') }}
#}
{% macro json_strict_value(json_col, json_path, data_type='varchar') -%}
    {{ adapter.dispatch('json_strict_value', 'open_learning')(json_col, json_path, data_type) }}
{%- endmacro %}

{% macro default__json_strict_value(json_col, json_path, data_type) -%}
    cast(json_extract(json_parse({{ json_col }}), {{ json_path }}) as {{ data_type }})
{%- endmacro %}

{% macro duckdb__json_strict_value(json_col, json_path, data_type) -%}
    cast(json_extract_string(cast({{ json_col }} as json), {{ json_path }}) as {{ data_type }})
{%- endmacro %}

{% macro starrocks__json_strict_value(json_col, json_path, data_type) -%}
    cast(get_json_string(cast({{ json_col }} as varchar), {{ json_path }}) as {{ data_type }})
{%- endmacro %}


{#
    array_transform: `lambda_body` applied to each element of an array, with the
    element bound to `element_name`.

    Usage:
      {{ array_transform('signatories', 'x', "cast(x as integer)") }}
#}
{% macro array_transform(array_expr, element_name, lambda_body) -%}
    {{ adapter.dispatch('array_transform', 'open_learning')(array_expr, element_name, lambda_body) }}
{%- endmacro %}

{% macro default__array_transform(array_expr, element_name, lambda_body) -%}
    transform({{ array_expr }}, {{ element_name }} -> {{ lambda_body }})
{%- endmacro %}

{% macro duckdb__array_transform(array_expr, element_name, lambda_body) -%}
    list_transform({{ array_expr }}, lambda {{ element_name }}: {{ lambda_body }})
{%- endmacro %}

{% macro starrocks__array_transform(array_expr, element_name, lambda_body) -%}
    array_map({{ element_name }} -> {{ lambda_body }}, {{ array_expr }})
{%- endmacro %}


{#
    json_to_varchar: a native JSON value as its JSON text. Trino cannot write a JSON
    value to an Iceberg v2 table, so an unnested JSON element needs this before it is
    selected.
#}
{% macro json_to_varchar(json_expr) -%}
    {{ adapter.dispatch('json_to_varchar', 'open_learning')(json_expr) }}
{%- endmacro %}

{% macro default__json_to_varchar(json_expr) -%}
    json_format({{ json_expr }})
{%- endmacro %}

{% macro duckdb__json_to_varchar(json_expr) -%}
    cast({{ json_expr }} as varchar)
{%- endmacro %}

{% macro starrocks__json_to_varchar(json_expr) -%}
    {# cast(json as varchar) drops the quotes from a JSON string ("/a" gives /a), so
       json_string() serializes the value. It writes ", " and ": " between items where
       Trino's json_format writes none; the regexp_replace matches each string literal or
       run of other characters and drops the whitespace after it, which leaves the
       whitespace inside strings alone.
       Still unlike Trino: StarRocks formats a number with a decimal point or exponent its
       own way (1.0 gives 1, 1e10 gives 1e+10), and does not escape characters outside the
       BMP as surrogate pairs. Both sort object keys of a JSON value. #}
    {{ starrocks_compact_json_text('json_string(' ~ json_expr ~ ')') }}
{%- endmacro %}

{% macro starrocks_compact_json_text(text_expr) -%}
    {# Drops the whitespace between JSON tokens of serialized JSON text, keeping the
       whitespace inside string literals. #}
    regexp_replace(
        {{ text_expr }}
        , '("(?:[^"\\\\]|\\\\.)*"|[^"\\s]+)\\s*'
        , '\\1'
    )
{%- endmacro %}


{#
    array_to_json_string: an array (of strings, numbers or JSON values) as JSON text.
    ['a', 'b'] -> '["a","b"]'.
#}
{% macro array_to_json_string(array_expr) -%}
    {{ adapter.dispatch('array_to_json_string', 'open_learning')(array_expr) }}
{%- endmacro %}

{% macro default__array_to_json_string(array_expr) -%}
    json_format(cast({{ array_expr }} as json))
{%- endmacro %}

{% macro duckdb__array_to_json_string(array_expr) -%}
    cast(to_json({{ array_expr }}) as varchar)
{%- endmacro %}

{% macro starrocks__array_to_json_string(array_expr) -%}
    {# StarRocks cannot cast an array to JSON (4.1.8: "Invalid type cast from
       array<varchar> to json"), so each element is encoded by json_object, from a
       one-key object whose wrapper is stripped as in starrocks__json_object_from_pairs,
       and the array is assembled as a string. json_object writes ": " after each key of
       an object element, which starrocks_compact_json_text drops. A number element, or one
       inside an object element, is written by StarRocks' JSON serializer, which formats
       some numbers unlike Trino (see starrocks__json_to_varchar). #}
    {{ starrocks_compact_json_text(
        "concat('[', array_join(array_map(_element -> regexp_extract(cast(json_object('v', _element) as varchar), "
        ~ starrocks_string_literal("'^\\{\"v\": (.*)\\}$'")
        ~ ", 1), " ~ array_expr ~ "), ','), ']')"
    ) }}
{%- endmacro %}


{#
    json_object_pair: a native JSON object with one key, for intra-query composition
    (see json_extract_json for why it must not be selected as a column on Trino).
#}
{% macro json_object_pair(key_expr, value_expr) -%}
    {{ adapter.dispatch('json_object_pair', 'open_learning')(key_expr, value_expr) }}
{%- endmacro %}

{% macro default__json_object_pair(key_expr, value_expr) -%}
    json_parse(json_object({{ key_expr }} : {{ value_expr }}))
{%- endmacro %}

{% macro duckdb__json_object_pair(key_expr, value_expr) -%}
    json_object({{ key_expr }}, {{ value_expr }})
{%- endmacro %}

{% macro starrocks__json_object_pair(key_expr, value_expr) -%}
    json_object({{ key_expr }}, {{ value_expr }})
{%- endmacro %}


{#
    json_nested_array_distinct_values: the distinct strings in a JSON array of arrays
    at `json_path`, sorted. '[["b", "a"], ["a"]]' -> ['a', 'b']. An absent path gives
    an empty array. Any other shape (a flat array, a string) raises on Trino; with
    lenient=true it gives an empty array too. lenient does not change the StarRocks SQL.
#}
{% macro json_nested_array_distinct_values(json_col, json_path, lenient=false) -%}
    coalesce(
        array_sort(array_distinct({{ 'array_flatten' if target.type == 'starrocks' else 'flatten' }}(
            {{ adapter.dispatch('json_extract_nested_varchar_array', 'open_learning')(json_col, json_path, lenient) }}
        )))
        , {{ empty_varchar_array() }}
    )
{%- endmacro %}

{% macro default__json_extract_nested_varchar_array(json_col, json_path, lenient=false) -%}
    {{ 'try_cast' if lenient else 'cast' }}(json_parse(json_query({{ json_col }}, 'lax {{ json_path | replace("'", "") }}')) as array(array(varchar)))
{%- endmacro %}

{% macro duckdb__json_extract_nested_varchar_array(json_col, json_path, lenient=false) -%}
    {{ 'try_cast' if lenient else 'cast' }}(json_extract({{ json_col }}, {{ json_path }}) as varchar[][])
{%- endmacro %}

{% macro starrocks__json_extract_nested_varchar_array(json_col, json_path, lenient=false) -%}
    {# StarRocks refuses a cast from JSON straight to array<array<varchar>>. #}
    array_map(
        inner_array -> cast(inner_array as array<varchar>)
        , cast(json_query(parse_json({{ json_col }}), {{ json_path }}) as array<json>)
    )
{%- endmacro %}

{#
    json_parse_varchar_array: a JSON string holding an array, as an array of varchar.
    '["a", "b"]' -> ['a', 'b']. Raises on malformed JSON and on JSON that isn't an array.
    A JSON null gives NULL.
#}
{% macro json_parse_varchar_array(json_col) -%}
    {{ adapter.dispatch('json_parse_varchar_array', 'open_learning')(json_col) }}
{%- endmacro %}

{% macro default__json_parse_varchar_array(json_col) -%}
    cast(json_parse({{ json_col }}) as array(varchar))
{%- endmacro %}

{% macro duckdb__json_parse_varchar_array(json_col) -%}
    cast(cast({{ json_col }} as json) as varchar[])
{%- endmacro %}

{% macro starrocks__json_parse_varchar_array(json_col) -%}
    {# parse_json doesn't raise: it reads text that isn't JSON, and a bare null, as a JSON
       string. So the failure is asserted, and null is matched on the text. The lambda
       binds the input so it is rendered once, as in starrocks_strict_convert_tz. #}
    array_map(
        json_text -> if(
            assert_true(
                json_text is null
                or coalesce(left(json_string(parse_json(json_text)), 1) = '[', false)
                or trim(json_text) = 'null'
                , 'text is not a JSON array'
            )
            , {{ starrocks__json_extract_varchar_array('json_text', "'$'") }}
            , null
        )
        , [{{ json_col }}]
    )[1]
{%- endmacro %}

{#
    json_parse_nested_varchar_array: a JSON string holding an array of arrays, as an
    array of varchar arrays to unnest. '[["a", "b"], ["c"]]' -> [['a', 'b'], ['c']].
    Raises on malformed JSON (not on StarRocks, which has no raising parse).
#}
{% macro json_parse_nested_varchar_array(json_col) -%}
    {{ adapter.dispatch('json_parse_nested_varchar_array', 'open_learning')(json_col) }}
{%- endmacro %}

{% macro default__json_parse_nested_varchar_array(json_col) -%}
    cast(json_parse({{ json_col }}) as array(array(varchar)))
{%- endmacro %}

{% macro duckdb__json_parse_nested_varchar_array(json_col) -%}
    cast(cast({{ json_col }} as json) as varchar[][])
{%- endmacro %}

{% macro starrocks__json_parse_nested_varchar_array(json_col) -%}
    {{ starrocks__json_extract_nested_varchar_array(json_col, "'$'") }}
{%- endmacro %}

{# base64url_decode_or_null: URL-safe base64 to UTF-8 text, NULL when it does not decode. #}
{% macro base64url_decode_or_null(string_expr) -%}
    {{ adapter.dispatch('base64url_decode_or_null', 'open_learning')(string_expr) }}
{%- endmacro %}

{% macro default__base64url_decode_or_null(string_expr) -%}
    try(from_utf8(from_base64url({{ string_expr }})))
{%- endmacro %}

{% macro duckdb__base64url_decode_or_null(string_expr) -%}
    {# DuckDB's from_base64 takes only the standard alphabet, padded. #}
    try(decode(from_base64(rpad(
        translate({{ string_expr }}, '-_', '+/')
        , cast(ceil(length({{ string_expr }}) / 4.0) * 4 as integer)
        , '='
    ))))
{%- endmacro %}

{% macro starrocks__base64url_decode_or_null(string_expr) -%}
    {# StarRocks has no from_base64url, and its from_base64 takes only the standard
       alphabet, padded. It returns NULL for most input that does not decode, but '' for
       a length of 1 mod 4 (a truncated value, which no encoder produces), so that case
       is NULL here, as Trino's try() makes it. #}
    case when length({{ string_expr }}) % 4 != 1 then from_base64(rpad(
        translate({{ string_expr }}, '-_', '+/')
        , cast(ceil(length({{ string_expr }}) / 4.0) * 4 as int)
        , '='
    )) end
{%- endmacro %}


{# json_object_from_pairs: a JSON object as varchar from [key, expression] pairs.
   StarRocks and DuckDB keep the pairs' order. Trino's json_object does not (the zendesk
   pairs come out as ticket_status, group_name, ticket_priority, ...), so compare parsed
   JSON, not strings, across engines. Values must be varchar, numeric or boolean: StarRocks'
   json_object rejects DATETIME and DATE, so cast those to varchar at the call site (Trino
   renders a timestamp in json_object as its varchar cast, so the cast changes nothing there).
   StarRocks also drops trailing zeros from a decimal (1.50 becomes 1.5); Trino keeps them. #}
{% macro json_object_from_pairs(pairs) -%}
    {{ adapter.dispatch('json_object_from_pairs', 'open_learning')(pairs) }}
{%- endmacro %}

{% macro default__json_object_from_pairs(pairs) -%}
    json_object(
        {%- for key, expr in pairs %}
        {% if not loop.first %}, {% endif %}'{{ key }}': {{ expr }}
        {%- endfor %}
    )
{%- endmacro %}

{% macro duckdb__json_object_from_pairs(pairs) -%}
    cast(json_object(
        {%- for key, expr in pairs %}
        {% if not loop.first %}, {% endif %}'{{ key }}', {{ expr }}
        {%- endfor %}
    ) as varchar)
{%- endmacro %}

{# StarRocks' JSON type sorts object keys and casts to varchar with ": " separators, so
   the object is assembled as a string in the pairs' order. Each value is still encoded
   by json_object (quotes, backslashes, control characters, null), from a one-key object
   whose wrapper is stripped. #}
{% macro starrocks__json_object_from_pairs(pairs) -%}
    concat('{', concat_ws(','
        {%- for key, expr in pairs %}
        , concat('"{{ key }}":', regexp_extract(cast(json_object('v', {{ expr }}) as varchar), {{ starrocks_string_literal("'^\\{\"v\": (.*)\\}$'") }}, 1))
        {%- endfor %}
    ), '}')
{%- endmacro %}


{#
    arbitrary: some non-null value of `expr` in the group, or NULL when every value is
    NULL. StarRocks has no arbitrary(). Its any_value() skips NULLs as Trino's arbitrary()
    does (checked on 4.1.6), and DuckDB's arbitrary() is first(), which can return NULL.
#}
{% macro arbitrary(expr) -%}
    {{ adapter.dispatch('arbitrary', 'open_learning')(expr) }}
{%- endmacro %}

{% macro default__arbitrary(expr) -%}
    arbitrary({{ expr }})
{%- endmacro %}

{% macro duckdb__arbitrary(expr) -%}
    any_value({{ expr }})
{%- endmacro %}

{% macro starrocks__arbitrary(expr) -%}
    any_value({{ expr }})
{%- endmacro %}


{#
    approx_percentile: the approximate `percentage` percentile of `expr`. Trino returns one
    of the group's own values, for a small group the one after the first
    floor(n * percentage). The other engines take that value exactly, so they can still
    differ from Trino's estimate on a large group. StarRocks' percentile_approx() and
    DuckDB's approx_quantile() interpolate, and StarRocks' percentile_disc() rounds the
    position up.
#}
{% macro approx_percentile(expr, percentage) -%}
    {{ adapter.dispatch('approx_percentile', 'open_learning')(expr, percentage) }}
{%- endmacro %}

{% macro default__approx_percentile(expr, percentage) -%}
    approx_percentile({{ expr }}, {{ percentage }})
{%- endmacro %}

{% macro duckdb__approx_percentile(expr, percentage) -%}
    list_sort(list({{ expr }}) filter (where {{ expr }} is not null))[
        cast(floor(count({{ expr }}) * {{ percentage }}) as integer) + 1
    ]
{%- endmacro %}

{% macro starrocks__approx_percentile(expr, percentage) -%}
    percentile_disc_lc({{ expr }}, {{ percentage }})
{%- endmacro %}


{#
    char_length: the number of characters in `string_expr`. Trino's and DuckDB's length()
    count characters; StarRocks' counts UTF-8 bytes (mitxpro problem answers summed 437,985
    bytes vs 423,312 characters, 2026-11-23), and its substr() counts characters.
#}
{% macro char_length(string_expr) -%}
    {{ adapter.dispatch('char_length', 'open_learning')(string_expr) }}
{%- endmacro %}

{% macro default__char_length(string_expr) -%}
    length({{ string_expr }})
{%- endmacro %}

{% macro starrocks__char_length(string_expr) -%}
    char_length({{ string_expr }})
{%- endmacro %}


{#
    split_part_or_null: field `index` (1-based) of `string` split on `delimiter`, or NULL
    when `string` or `index` is NULL or `string` has fewer fields than `index`, as Trino's
    split_part() does.
    StarRocks' split_part() returns '' for both (checked on 4.1.6) and DuckDB's returns ''
    past the last field, so both count the fields first.
#}
{% macro split_part_or_null(string, delimiter, index) -%}
    {{ adapter.dispatch('split_part_or_null', 'open_learning')(string, delimiter, index) }}
{%- endmacro %}

{% macro default__split_part_or_null(string, delimiter, index) -%}
    split_part({{ string }}, {{ delimiter }}, {{ index }})
{%- endmacro %}

{% macro duckdb__split_part_or_null(string, delimiter, index) -%}
    {{ starrocks__split_part_or_null(string, delimiter, index) }}
{%- endmacro %}

{% macro starrocks__split_part_or_null(string, delimiter, index) -%}
    case
        when
            ({{ string }}) is null
            or ({{ index }}) is null
            or ({{ index }}) > (length({{ string }}) - length(replace({{ string }}, {{ delimiter }}, '')))
            / length({{ delimiter }}) + 1
            then null
        else split_part({{ string }}, {{ delimiter }}, {{ index }})
    end
{%- endmacro %}


{#
    array_sort: `array_expr` in ascending order with NULL elements last, as Trino's
    array_sort() orders them. StarRocks' array_sort() puts NULLs first (checked on 4.1.6).
#}
{% macro array_sort(array_expr) -%}
    {{ adapter.dispatch('array_sort', 'open_learning')(array_expr) }}
{%- endmacro %}

{% macro default__array_sort(array_expr) -%}
    array_sort({{ array_expr }})
{%- endmacro %}

{% macro starrocks__array_sort(array_expr) -%}
    array_concat(
        array_sort(array_filter(sort_elem -> sort_elem is not null, {{ array_expr }}))
        , array_filter(sort_elem -> sort_elem is null, {{ array_expr }})
    )
{%- endmacro %}


{#
    array_agg_filter: array_agg([distinct] expr [order by order_by]) filter (where condition).
    NULL when no row meets `condition`, and NULL elements are kept, as in Trino.

    StarRocks rewrites an aggregate FILTER into array_agg_if(), which on 4.1.6 puts a NULL in
    the array for every row that fails the condition, and rejects it outright with an
    ORDER BY. So StarRocks aggregates (condition, expr) pairs in order and drops the pairs
    whose condition is not true.

    `order_by` is passed through, so its NULL ordering is the engine's: an ascending key
    sorts NULLs last on Trino and first on StarRocks unless it says `nulls last`, which
    the null_ordering check of `ol-dbt validate` requires.

    With `distinct`, Trino only accepts `expr` itself as the ORDER BY, so `order_by` must be
    `expr` ascending (`nulls last` is accepted). StarRocks then sorts after array_distinct()
    with array_sort(), NULLs last as in Trino, rather than relying on array_distinct() to
    keep the aggregated order: its planner rewrites array_distinct(array_agg(x)) into
    array_agg_distinct(x), which does not keep it.
#}
{% macro array_agg_filter(expr, condition, order_by=none, distinct=false) -%}
    {{ adapter.dispatch('array_agg_filter', 'open_learning')(expr, condition, order_by, distinct) }}
{%- endmacro %}

{% macro default__array_agg_filter(expr, condition, order_by=none, distinct=false) -%}
    array_agg({% if distinct %}distinct {% endif %}{{ expr }}{% if order_by %} order by {{ order_by }}{% endif %}) filter (where {{ condition }})
{%- endmacro %}

{% macro starrocks__array_agg_filter(expr, condition, order_by=none, distinct=false) -%}
    {%- set key = expr | trim | lower -%}
    {%- set ascending = [key, key ~ ' asc', key ~ ' nulls last', key ~ ' asc nulls last'] -%}
    {%- if distinct and order_by and (order_by | trim | lower) not in ascending -%}
        {{ exceptions.raise_compiler_error(
            "array_agg_filter: with distinct=true, order_by must be the aggregated expression in "
            ~ "ascending order ('" ~ expr ~ " nulls last'), got '" ~ order_by ~ "'"
        ) }}
    {%- endif -%}
    {%- set kept -%}
        array_map(
            agg_elem -> agg_elem.v
            , array_filter(
                agg_elem -> agg_elem.k
                , array_agg(
                    named_struct('k', coalesce({{ condition }}, false), 'v', {{ expr }})
                    {%- if order_by %} order by {{ order_by }}{% endif %}
                )
            )
        )
    {%- endset -%}
    case
        when count(case when {{ condition }} then 1 end) > 0
            then {% if distinct and order_by %}{{ starrocks__array_sort('array_distinct(' ~ kept ~ ')') }}
            {%- elif distinct %}array_distinct({{ kept }})
            {%- else %}{{ kept }}{% endif %}
    end
{%- endmacro %}


{#
    byte_length: the length of a string in UTF-8 bytes. Trino's and DuckDB's length()
    count characters; StarRocks' counts bytes.
#}
{% macro byte_length(string_expr) -%}
    {{ adapter.dispatch('byte_length', 'open_learning')(string_expr) }}
{%- endmacro %}

{% macro default__byte_length(string_expr) -%}
    length(to_utf8({{ string_expr }}))
{%- endmacro %}

{% macro duckdb__byte_length(string_expr) -%}
    strlen({{ string_expr }})
{%- endmacro %}

{% macro starrocks__byte_length(string_expr) -%}
    length({{ string_expr }})
{%- endmacro %}
