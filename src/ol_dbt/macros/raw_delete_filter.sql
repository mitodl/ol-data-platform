{#-
    Return a predicate over `relation` (the raw table) that drops the records
    the source has deleted, or none when the table needs no filter or cannot
    be filtered now. raw_history_snapshot applies it so that a deleted record
    leaves the snapshot's input and gets a dbt_is_deleted row, and staging
    applies it through live_raw_rows, so the two agree on what is deleted.

    Which tables, and how, comes from raw_delete_filter_map(), generated from
    the ingestion inventory by `ol-dbt inventory history --write`
    (INGESTION_INVENTORY_SPEC.md §11). Decided 2026-10-29 on witan task
    tk-delete-capture-for-dlt-migrated-sources-reconcil-826b18.

    `keyset`: an incrementally loaded database table never loses a deleted
    row in raw, so ol_dlt.keyset reads the source's current keys into
    `<raw_table>__keyset` after each load. A raw row is kept when its key is in
    the keyset, or when the loader wrote it after the keyset read started, less
    var('raw_keyset_trust_margin_minutes', 60): such a row existed when the
    keyset was read, and the margin covers replica lag and clock skew. Inside
    the margin a delete waits one load; it is never recorded falsely.
    - a lake not in the table's keyset_lakes (the unit's `history.keyset_lakes`,
      where its keysets run): no filter. The lake decides this rather than a
      lookup of the keyset table, because dbt does not cache source schemas, so
      a lookup lists the whole raw schema for every model. On StarRocks that
      took 8-15 s to plan per model on QA's 2,744 raw tables (2026-11-17).
    - a lake in keyset_lakes whose keyset table is missing: the build fails on
      the missing table.
    - an empty keyset: raises, since every key would read as deleted.
    - a keyset older than its max_age_hours (two load intervals): still
      applied, and logged. Every key it lacks was deleted before it was read,
      and every row loaded since is kept by the loader-time clause, so updates
      are recorded and later deletes wait. Running unfiltered instead would
      bring every key already recorded as deleted back as an open version,
      because raw still holds its row (owner decision 2026-11-10, replacing
      826b18 decision 3 for this filter). The keyset's freshness check is
      what alerts on a stale keyset.

    `latest_load`: a dlt merge feed that re-reads the whole source each load
    keeps rows the source dropped, so only the newest load's rows are kept.

    The checks that query the keyset run for `snapshot`, `build` and `run`, the
    commands that write a filtered table, so an empty keyset raises before a
    staging model is written empty.
-#}
{% macro raw_delete_filter(raw_table, relation) %}
    {%- set spec = raw_delete_filter_map().get(raw_table) -%}
    {%- if spec is none or not execute -%}
        {{ return(none) }}
    {%- endif -%}
    {#- A lake another loader fills (dlt in QA for an Airbyte unit) stamps its own column. -#}
    {%- set loader_time = spec.get('lake_loader_time_columns', {}).get(raw_data_lake(), spec['loader_time_column']) -%}
    {%- if spec['kind'] == 'latest_load' -%}
        {{ return(loader_time ~ " = (select max(" ~ loader_time ~ ") from " ~ relation ~ ")") }}
    {%- endif -%}

    {%- if raw_data_lake() not in spec['keyset_lakes'] -%}
        {{ log("raw_delete_filter " ~ raw_table ~ ": no keyset in the " ~ raw_data_lake() ~ " lake, so deletes are not filtered", info=true) }}
        {{ return(none) }}
    {%- endif -%}
    {%- set keyset = relation.incorporate(path={'identifier': relation.identifier ~ '__keyset'}) -%}
    {%- if flags.WHICH in ['snapshot', 'build', 'run'] -%}
        {%- set check_sql -%}
            select
                count(*)
                , case
                    when max(_keyset_read_started_at)
                        < {{ dbt.dateadd('hour', -spec['max_age_hours'], current_timestamptz()) }}
                    then 1 else 0
                end
            from {{ keyset }}
        {%- endset -%}
        {%- set row = run_query(check_sql).rows[0] -%}
        {%- if (row[0] or 0) | int == 0 -%}
            {{ exceptions.raise_compiler_error(
                "raw_delete_filter: " ~ keyset ~ " is empty, which would mark every "
                ~ raw_table ~ " record deleted"
            ) }}
        {%- endif -%}
        {%- if row[1] | int == 1 -%}
            {{ log(
                "raw_delete_filter " ~ raw_table ~ ": keyset older than "
                ~ spec['max_age_hours'] ~ " hours; deletes after its read wait for a fresh one",
                info=true
            ) }}
        {%- endif -%}
    {%- endif -%}
    {%- if loader_time == '_dlt_load_id' -%}
        {%- set loaded_at = dlt_load_id_timestamp(loader_time) -%}
    {%- elif loader_time == '_airbyte_extracted_at' -%}
        {%- set loaded_at = airbyte_extracted_at_timestamp(loader_time) -%}
    {%- else -%}
        {%- set loaded_at = loader_time -%}
    {%- endif -%}
    {%- set trusted_after = dbt.dateadd(
        'minute', -var('raw_keyset_trust_margin_minutes', 60), 'max(live_keys._keyset_read_started_at)'
    ) -%}
    {#- Qualified, so a keyset without the key column fails rather than the
        subquery binding the raw table's column and keeping every row. -#}
    {{ return(
        "(" ~ spec['key'] ~ " in (select live_keys." ~ spec['key'] ~ " from " ~ keyset ~ " as live_keys)"
        ~ " or " ~ loaded_at ~ " > (select " ~ trusted_after ~ " from " ~ keyset ~ " as live_keys))"
    ) }}
{% endmacro %}


{#-
    Select every column of a raw table, less the records raw_delete_filter
    says the source deleted. A staging model reads a table in
    raw_delete_filter_map() through this rather than through source(), and
    `ol-dbt validate`'s raw_delete_filter check refuses one that doesn't, so
    staging serves the same records the raw history snapshot keeps open.
    `relation` defaults to the table's ol_warehouse_raw_data source.
-#}
{% macro live_raw_rows(raw_table, relation=none) %}
    {%- set relation = relation if relation is not none else source('ol_warehouse_raw_data', raw_table) -%}
    {%- set delete_filter = raw_delete_filter(raw_table, relation) -%}
    select * from {{ relation }}
    {%- if delete_filter %}
    where {{ delete_filter }}
    {%- endif %}
{% endmacro %}


{#- dlt's `_dlt_load_id` is the load's start time in Unix seconds, as a string. -#}
{% macro dlt_load_id_timestamp(column) -%}
    {{ adapter.dispatch('dlt_load_id_timestamp', 'open_learning')(column) }}
{%- endmacro %}

{% macro default__dlt_load_id_timestamp(column) -%}
    from_unixtime(cast({{ column }} as double))
{%- endmacro %}

{% macro duckdb__dlt_load_id_timestamp(column) -%}
    to_timestamp(cast({{ column }} as double))
{%- endmacro %}

{% macro starrocks__dlt_load_id_timestamp(column) -%}
    cast(from_unixtime(cast(cast({{ column }} as double) as bigint)) as datetime)
{%- endmacro %}


{#- Airbyte's Iceberg destination writes `_airbyte_extracted_at` as epoch
    milliseconds (bigint), on every raw table in both lakes (2026-11-30). -#}
{% macro airbyte_extracted_at_timestamp(column) -%}
    {{ adapter.dispatch('airbyte_extracted_at_timestamp', 'open_learning')(column) }}
{%- endmacro %}

{% macro default__airbyte_extracted_at_timestamp(column) -%}
    from_unixtime({{ column }} / 1000e0)
{%- endmacro %}

{% macro duckdb__airbyte_extracted_at_timestamp(column) -%}
    to_timestamp({{ column }} / 1000.0)
{%- endmacro %}

{% macro starrocks__airbyte_extracted_at_timestamp(column) -%}
    cast(from_unixtime(cast({{ column }} / 1000 as bigint)) as datetime)
{%- endmacro %}
