{% macro tracking_log_load_watermark(
    load_column='_dlt_load_id', stored_column='useractivity_load_id', lookback_seconds=10800
) %}
    {#-
        The incremental filter for a tracking-log user_activity model: raw rows from
        loads at or after the newest load already in {{ this }}, less a lookback.

        An event-time watermark (`time` > max(useractivity_timestamp)) skips every row
        whose file lands after a build has already passed its event time, which
        late-arriving logs do every day (0.07-0.47% of rows per source over 60 days,
        measured 2026-11-04). The load id orders rows by when they were loaded, so a
        late row is picked up by the first build after its load.

        dlt's _dlt_load_id is the load's unix timestamp as text with a fixed 10-digit
        integer part, so text order is load order. The bound is inlined as a literal,
        so Iceberg can skip every raw file whose load id range is below it.

        The bound is the stored maximum less `lookback_seconds` (3 hours), compared
        with >=. A load that commits after a newer one (an overlapping manual run), or
        one load written in several commits with a build in between, would otherwise
        be skipped. The rows re-read from the lookback replace themselves through the
        model's unique_key and delete+insert.

        The first build after the column is added has no stored load id. That build
        falls back to the event-time watermark, as before; the following builds use
        the load id.

        The tracking_log_reprocess_* vars replace this filter with an event-date
        range (tracking_log_reprocess_range).
    -#}
    {%- set reprocess_range = tracking_log_reprocess_range(load_column) -%}
    {%- if reprocess_range is not none -%}
        {{ reprocess_range }}
    {%- else -%}
        {%- set stored_load_id = stored_dlt_load_id(stored_column) -%}
        {%- if stored_load_id is none -%}
            {{ adapter.quote('time') }} > (select max(this.useractivity_timestamp) from {{ this }} as this)
        {%- else -%}
            {{ load_column }} >= '{{ dlt_load_id_floor(stored_load_id, lookback_seconds) }}'
        {%- endif -%}
    {%- endif -%}
{% endmacro %}


{% macro tracking_log_reprocess_range(load_column=none) %}
    {#-
        The raw rows a tracking-log user_activity build reads when the
        tracking_log_reprocess_* vars are set, as a predicate on the raw `time` text,
        or none when neither var is set.

        `time` is in every tracking-log model's unique_key, so an event-date range
        holds every copy of the keys it reads. Builds over disjoint ranges are
        independent: each deduplicates its own keys and its delete+insert touches
        no other range's rows, so a failed range after the first can be built again
        on its own. (The first range is a --full-refresh, so rerunning it drops the
        later ones. A key can also reach two ranges if the same instant was logged
        with offsets that put it on two local dates; Open edX logs UTC.) That is how
        a model too large for one query (a
        StarRocks rebuild from raw spills to S3 and runs past insert_timeout) is
        rebuilt from raw:

            --full-refresh --vars '{tracking_log_reprocess_before: "2019-01-01"}'
            --vars '{tracking_log_reprocess_from: "2019-01-01", tracking_log_reprocess_before: "2020-01-01"}'
            ...
            --vars '{tracking_log_reprocess_from: "2025-01-01"}'

        then a build with no vars to return to the model's own watermark. The dates
        compare with the raw text, so a range holds the events whose first 10
        characters fall in it. An event logged with a non-UTC offset belongs to the
        range of its local date, which is still exactly one range.

        `tracking_log_reprocess_from` alone, on an existing table, reprocesses from
        that date through today, e.g. to backfill rows an earlier event-time
        watermark skipped. The model's unique_key and delete+insert replace the rows
        already there.

        A dlt-loaded model passes `load_column`. For it, set `raw_load_id_before`
        on every range to a load that had finished when the rebuild started: the
        first build with no vars then reads every load from the newest stored one
        less the lookback, so a late file that landed during the rebuild with an
        event date in a range already built is read then. Without the bound, a
        late file loaded more than the 3-hour lookback before the last range ran
        is never read.

        Both bounds are literals on the raw column, not on substr(), so Iceberg
        can skip every raw file whose `time` range lies outside them.
    -#}
    {%- set after = reprocess_date_var('tracking_log_reprocess_from') -%}
    {%- set before = reprocess_date_var('tracking_log_reprocess_before') -%}
    {%- if after is none and before is none -%}
        {%- do return(none) -%}
    {%- endif -%}
    {%- if after is not none and before is not none and after >= before -%}
        {{ exceptions.raise_compiler_error(
            "tracking_log_reprocess_from (" ~ after ~ ") must be before tracking_log_reprocess_before ("
            ~ before ~ ")."
        ) }}
    {%- endif -%}
    {%- if execute and after is not none and not is_incremental() -%}
        {#- A first build or --full-refresh replaces the table with what it reads, so
            one starting at `after` would drop every earlier event. -#}
        {{ exceptions.raise_compiler_error(
            "tracking_log_reprocess_from requires an existing table. "
            ~ "Build the first range with tracking_log_reprocess_before alone."
        ) }}
    {%- endif -%}
    {%- if execute and after is none and is_incremental() -%}
        {#- An incremental build bounded only above would read every earlier event
            again, outside the model's watermark. -#}
        {{ exceptions.raise_compiler_error(
            "tracking_log_reprocess_before on an existing table needs tracking_log_reprocess_from. "
            ~ "Use it alone only with --full-refresh, for the first range."
        ) }}
    {%- endif -%}
    {%- set conditions = [] -%}
    {%- if after is not none -%}
        {%- do conditions.append(adapter.quote('time') ~ " >= '" ~ after ~ "'") -%}
    {%- endif -%}
    {%- if before is not none -%}
        {%- do conditions.append(adapter.quote('time') ~ " < '" ~ before ~ "'") -%}
    {%- endif -%}
    {%- if var('raw_load_id_from', none) is not none -%}
        {{ exceptions.raise_compiler_error(
            "raw_load_id_from does not apply to a tracking-log reprocess range. Set raw_load_id_before alone."
        ) }}
    {%- endif -%}
    {%- if load_column is not none and var('raw_load_id_before', none) is not none -%}
        {%- do conditions.append(dlt_load_id_window(none, load_column)) -%}
    {%- endif -%}
    {%- do return(conditions | join(' and ')) -%}
{% endmacro %}


{% macro tracking_log_reprocess_delete_predicates() %}
    {#-
        The incremental_predicates of a tracking-log user_activity model: during a
        reprocess range after the first, bounds on the stored useractivity_timestamp
        that let the delete+insert DELETE skip the files of every earlier range but
        the one before it. (That range's insert wrote its rows in no time order, so
        nearly each of its files holds a row from its last day, inside the widened
        lower bound.) Without them the DELETE scans the whole target on every
        range, and the target grows with each range.

        useractivity_timestamp is in the unique_key, so a stored row the DELETE
        matches has the same text as a batch row, and a batch row's date is the
        raw `time` date in the range, or a day off where the engine renders the
        time in UTC. The bounds are a day wider on each side, so they can only
        skip files with no matching row, never change what is deleted.

        Empty outside a reprocess range, and for the first range, which is a
        --full-refresh with no DELETE.
    -#}
    {%- set after = reprocess_date_var('tracking_log_reprocess_from') -%}
    {%- set before = reprocess_date_var('tracking_log_reprocess_before') -%}
    {%- if after is none -%}
        {%- do return([]) -%}
    {%- endif -%}
    {%- set column = adapter.dispatch('delete_insert_target_column')('useractivity_timestamp') -%}
    {%- set one_day = modules.datetime.timedelta(days=1) -%}
    {%- set predicates = [
        column ~ " >= '" ~ (modules.datetime.date.fromisoformat(after) - one_day).isoformat() ~ "'"
    ] -%}
    {%- if before is not none -%}
        {%- do predicates.append(
            column ~ " < '" ~ (modules.datetime.date.fromisoformat(before) + one_day).isoformat() ~ "'"
        ) -%}
    {%- endif -%}
    {%- do return(predicates) -%}
{% endmacro %}


{#-
    A target column as an incremental_predicate of a delete+insert build names
    it. dbt-trino applies the predicates outside its EXISTS, where the target is
    the only relation in scope. starrocks_delete_insert applies them inside it,
    and dbt-duckdb in a DELETE ... USING. Both have the batch in scope too, under
    the same column names, so the target's name or alias has to qualify it there.
-#}
{% macro default__delete_insert_target_column(column) %}
    {%- do return(column) -%}
{% endmacro %}


{% macro duckdb__delete_insert_target_column(column) %}
    {%- do return('DBT_INCREMENTAL_TARGET.' ~ column) -%}
{% endmacro %}


{% macro starrocks__delete_insert_target_column(column) %}
    {%- do return(this.identifier ~ '.' ~ column) -%}
{% endmacro %}


{% macro reprocess_date_var(name) %}
    {#-
        A range-rebuild var that holds a date: its value as 'YYYY-MM-DD' text, or
        none when unset. --vars parses an unquoted date as a date, so the value is
        read as text either way.
    -#}
    {%- set value = var(name, none) -%}
    {%- if value is none -%}
        {%- do return(none) -%}
    {%- endif -%}
    {%- if not modules.re.fullmatch('[0-9]{4}-[0-9]{2}-[0-9]{2}', value | string) -%}
        {{ exceptions.raise_compiler_error(name ~ " must be a YYYY-MM-DD date, got: " ~ value) }}
    {%- endif -%}
    {%- do return(value | string) -%}
{% endmacro %}
