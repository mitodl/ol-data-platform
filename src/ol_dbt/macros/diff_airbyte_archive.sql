{#-
    Compare each archived Airbyte table with the raw table the unit's first
    production dlt load wrote, before dbt automation reads it
    (INGESTION_INVENTORY_SPEC.md "10.5 The per-unit cutover recipe"). Run
    through `ol-dbt inventory archive-diff <unit>`, which reads the table list
    from the unit's inventory file:

        dbt run-operation diff_airbyte_archive --args '{tables: [...]}'

    Reads only. For each table it logs the row counts, the keys found on one
    side only, and the columns found on one side only. For every other column
    it logs how many keys on both sides hold a different value, how many of
    those keep the same `updated_on` (a loader difference, or a bulk update
    Django's auto_now did not stamp), how many loaded values do not cast to
    the archive's type, and whether raw
    holds the column with no value at all. dlt writes a table of its own (the
    cutover takes the Airbyte table out of the catalog first), so a column
    dlt does not load is listed as in the archive only.

    Loader columns (`_airbyte_*`, `_ab_*`, `_dlt_*`) are left out, and so are
    the columns the archive itself leaves out (raw_history_secret_patterns()
    and the table's `exclude_columns`). A side that has `_airbyte_extracted_at`
    is read at its latest row per key, so an append table compares its current
    version. So is the raw side of a unit whose dlt source appends, by
    `_dlt_load_id`, so a key loaded twice counts once. A column whose type on
    either side is nested or binary is listed and not compared, since some of
    those pairs do not cast at all.

    Expected differences: keys deleted at the source since Airbyte first read
    them are in the archive only, and rows changed between the last Airbyte
    sync and the load differ in `updated_on` as well as in what changed.

    A table with no archive is reported, the others are still compared, and
    the run then fails.

    Args:
        tables: list of {raw_table, primary_key, exclude_columns,
            dlt_appends}. A table with no primary_key, or one whose key is not
            in both tables, gets row counts only. dlt_appends (default false)
            reads raw at its latest load per key.
-#}
{% macro diff_airbyte_archive(tables) %}
    {%- set schemas = airbyte_archive_schemas() -%}
    {%- set patterns = raw_history_secret_patterns() -%}
    {%- set missing = [] -%}
    {{ log("Comparing " ~ tables | length ~ " table(s) in " ~ schemas[0] ~ " with their archives in " ~ schemas[1], info=True) }}
    {%- for table in tables -%}
        {%- set archive_relation = adapter.get_relation(
            database=target.database, schema=schemas[1], identifier='airbyte_archive__' ~ table['raw_table']
        ) -%}
        {%- set raw_relation = adapter.get_relation(
            database=target.database, schema=schemas[0], identifier=table['raw_table']
        ) -%}
        {%- if archive_relation is none or raw_relation is none -%}
            {%- do missing.append(table['raw_table']) -%}
            {{ log(table['raw_table'] ~ ": " ~ ("no archive" if archive_relation is none else "no raw table") ~ ", not compared", info=True) }}
            {%- continue -%}
        {%- endif -%}
        {%- set excluded = table.get('exclude_columns', []) | map('lower') | list -%}
        {%- set archive_side = airbyte_archive_diff_columns(archive_relation, patterns, excluded) -%}
        {%- set raw_side = airbyte_archive_diff_columns(raw_relation, patterns, excluded, table.get('dlt_appends', false)) -%}
        {%- set archive_columns = archive_side['columns'] -%}
        {%- set raw_columns = raw_side['columns'] -%}
        {%- set common = [] -%}
        {%- set only_archive = [] -%}
        {%- for name in archive_columns | sort -%}
            {%- do (common if name in raw_columns else only_archive).append(name) -%}
        {%- endfor -%}
        {%- set only_raw = raw_columns | reject('in', archive_columns) | sort | list -%}
        {%- set key = table.get('primary_key', []) | map('lower') | list -%}
        {%- set comparable = [] -%}
        {%- set skipped = [] -%}
        {%- for name in common -%}
            {%- if airbyte_archive_diff_comparable(archive_columns[name].data_type)
                and airbyte_archive_diff_comparable(raw_columns[name].data_type) -%}
                {%- do comparable.append(name) -%}
            {%- else -%}
                {%- do skipped.append(name) -%}
            {%- endif -%}
        {%- endfor -%}
        {%- set keyed = key and (key | reject('in', comparable) | list | length == 0) -%}
        {%- set compared = comparable | reject('in', key) | list -%}

        {%- set summary = table['raw_table'] ~ ": archive " ~ archive_row_count(archive_relation)
            ~ " rows, raw " ~ archive_row_count(raw_relation) ~ " rows" -%}
        {%- if keyed -%}
            {%- set changed = compared.index('updated_on') if 'updated_on' in compared else none -%}
            {%- set aggregates = [
                "count(case when loaded_key_0 is null then 1 end)",
                "count(case when archived_key_0 is null then 1 end)",
                "count(case when archived_key_0 is not null and loaded_key_0 is not null then 1 end)",
            ] -%}
            {%- for name in compared -%}
                {%- set i = loop.index0 -%}
                {%- set loaded = airbyte_archive_diff_cast('loaded_' ~ i, archive_columns[name].data_type) -%}
                {%- set both = "archived_key_0 is not null and loaded_key_0 is not null" -%}
                {%- set differs = "(archived_" ~ i ~ " is null and " ~ loaded ~ " is not null)"
                    ~ " or (archived_" ~ i ~ " is not null and " ~ loaded ~ " is null)"
                    ~ " or archived_" ~ i ~ " <> " ~ loaded -%}
                {%- if changed is not none -%}
                    {%- set loaded_changed = airbyte_archive_diff_cast('loaded_' ~ changed, archive_columns['updated_on'].data_type) -%}
                    {%- set same_change = "archived_" ~ changed ~ " = " ~ loaded_changed -%}
                {%- else -%}
                    {%- set same_change = "1 = 0" -%}
                {%- endif -%}
                {%- do aggregates.append("count(case when " ~ both ~ " and (" ~ differs ~ ") then 1 end)") -%}
                {%- do aggregates.append("count(case when " ~ both ~ " and (" ~ differs ~ ") and " ~ same_change ~ " then 1 end)") -%}
                {#- The last three count every row of their side, keys found on
                    one side only included: a value that does not cast is a
                    loader problem wherever its key is, and a column is empty
                    only if no raw row holds a value. -#}
                {%- do aggregates.append("count(case when loaded_" ~ i ~ " is not null and " ~ loaded ~ " is null then 1 end)") -%}
                {%- do aggregates.append("count(case when loaded_" ~ i ~ " is not null then 1 end)") -%}
                {%- do aggregates.append("count(case when archived_" ~ i ~ " is not null then 1 end)") -%}
            {%- endfor -%}
            {%- set selected = [] -%}
            {%- for name in key -%}
                {%- do selected.append("archived." ~ adapter.quote(name) ~ " as archived_key_" ~ loop.index0) -%}
                {%- do selected.append("loaded." ~ adapter.quote(name) ~ " as loaded_key_" ~ loop.index0) -%}
            {%- endfor -%}
            {%- for name in compared -%}
                {%- do selected.append("archived." ~ adapter.quote(name) ~ " as archived_" ~ loop.index0) -%}
                {%- do selected.append("loaded." ~ adapter.quote(name) ~ " as loaded_" ~ loop.index0) -%}
            {%- endfor -%}
            {%- set joins = [] -%}
            {%- for name in key -%}
                {%- do joins.append("archived." ~ adapter.quote(name) ~ " = "
                    ~ airbyte_archive_diff_cast("loaded." ~ adapter.quote(name), archive_columns[name].data_type)) -%}
            {%- endfor -%}
            {%- set diff_sql -%}
                select {{ aggregates | join(', ') }}
                from (
                    select {{ selected | join(', ') }}
                    from ({{ airbyte_archive_diff_side(archive_relation, key, compared, archive_side['order_by']) }}) as archived
                    full outer join ({{ airbyte_archive_diff_side(raw_relation, key, compared, raw_side['order_by']) }}) as loaded
                        on {{ joins | join(' and ') }}
                ) as joined
            {%- endset -%}
            {%- set row = run_query(diff_sql).rows[0] -%}
            {%- set summary = summary ~ "; keys only in the archive " ~ row[0] ~ ", only in raw " ~ row[1] ~ ", in both " ~ row[2] -%}
        {%- elif key -%}
            {%- set summary = summary ~ "; key " ~ key | join(', ') ~ " is not comparable in both tables, so only rows are counted" -%}
        {%- else -%}
            {%- set summary = summary ~ "; no primary_key, so only rows are counted" -%}
        {%- endif -%}
        {{ log(summary, info=True) }}
        {%- if not raw_side['dlt_loaded'] -%}
            {{ log("  raw has no _dlt_load_id column, so dlt has not loaded it", info=True) }}
        {%- elif run_query("select count(*) from " ~ raw_relation ~ " where _dlt_load_id is not null").columns[0].values()[0] | int == 0 -%}
            {#- dlt widens the table's schema before it writes rows, so a load
                that failed after that leaves the column on Airbyte's rows. -#}
            {{ log("  raw has a _dlt_load_id column but no row with a value, so no dlt load has written it", info=True) }}
        {%- endif -%}
        {%- if only_archive -%}
            {{ log("  columns only in the archive: " ~ only_archive | join(', '), info=True) }}
        {%- endif -%}
        {%- if only_raw -%}
            {{ log("  columns only in raw: " ~ only_raw | join(', '), info=True) }}
        {%- endif -%}
        {%- if skipped -%}
            {{ log("  not compared (nested or binary type): " ~ skipped | join(', '), info=True) }}
        {%- endif -%}
        {%- if keyed -%}
            {%- for name in compared -%}
                {%- set base = 3 + 5 * loop.index0 -%}
                {%- set differ = row[base] | int -%}
                {%- set unchanged = row[base + 1] | int -%}
                {%- set uncast = row[base + 2] | int -%}
                {%- set loaded_values = row[base + 3] | int -%}
                {%- set archived_values = row[base + 4] | int -%}
                {%- set types = " (archive " ~ archive_columns[name].data_type ~ ", raw " ~ raw_columns[name].data_type ~ ")" -%}
                {%- if loaded_values == 0 and archived_values > 0 -%}
                    {{ log("  " ~ name ~ types ~ ": null in every raw row, while " ~ archived_values
                        ~ " archived rows hold a value; check whether the dlt source loads it", info=True) }}
                {%- elif differ or uncast -%}
                    {{ log("  " ~ name ~ types ~ ": " ~ differ ~ " differ"
                        ~ (", " ~ unchanged ~ " of them with the same updated_on" if changed is not none and name != 'updated_on' else "")
                        ~ (", " ~ uncast ~ " raw values (any key) do not cast" if uncast else ""), info=True) }}
                {%- endif -%}
            {%- endfor -%}
        {%- endif -%}
    {%- endfor -%}
    {%- if missing -%}
        {{ exceptions.raise_compiler_error(
            "diff_airbyte_archive: " ~ missing | length ~ " table(s) not compared, see above: " ~ missing | join(', ')
        ) }}
    {%- endif -%}
{% endmacro %}


{#- {'columns': {lowercased name: column}, 'order_by': the column that orders
    the side's rows per key, or none, 'dlt_loaded': whether it has
    _dlt_load_id}, with loader columns and the archive's exclusions left out of
    'columns'. _airbyte_extracted_at orders a side that has it. _dlt_load_id
    orders one that dlt appends to (dlt_appends); dlt's load ids increase with
    time (dlt.common.storages.load_package.create_load_id). -#}
{% macro airbyte_archive_diff_columns(relation, patterns, excluded, dlt_appends=false) %}
    {%- set columns = {} -%}
    {%- set names = [] -%}
    {%- for column in adapter.get_columns_in_relation(relation) -%}
        {%- set name = column.name | lower -%}
        {%- do names.append(name) -%}
        {%- set secret = namespace(found=false) -%}
        {%- for pattern in patterns if pattern in name -%}
            {%- set secret.found = true -%}
        {%- endfor -%}
        {%- if not (secret.found or name in excluded or name.startswith(('_airbyte_', '_ab_', '_dlt_'))) -%}
            {%- do columns.update({name: column}) -%}
        {%- endif -%}
    {%- endfor -%}
    {%- if '_airbyte_extracted_at' in names -%}
        {%- set order_by = '_airbyte_extracted_at' -%}
    {%- elif dlt_appends and '_dlt_load_id' in names -%}
        {%- set order_by = '_dlt_load_id' -%}
    {%- else -%}
        {%- set order_by = none -%}
    {%- endif -%}
    {{ return({
        'columns': columns,
        'order_by': order_by,
        'dlt_loaded': '_dlt_load_id' in names,
    }) }}
{% endmacro %}


{% macro airbyte_archive_diff_comparable(data_type) %}
    {{ return(not (data_type | lower).startswith(('row', 'array', 'map', 'struct', 'json', 'varbinary', 'binary'))) }}
{% endmacro %}


{#- One side of the comparison: the key and compared columns, at the latest
    row per key when order_by names a column. -#}
{% macro airbyte_archive_diff_side(relation, key, columns, order_by) %}
    {%- set selected = [] -%}
    {%- for name in key + columns -%}
        {%- do selected.append(adapter.quote(name)) -%}
    {%- endfor -%}
    {%- if order_by -%}
        select {{ selected | join(', ') }} from (
            select {{ selected | join(', ') }},
                row_number() over (
                    partition by {% for name in key %}{{ ', ' if not loop.first }}{{ adapter.quote(name) }}{% endfor %}
                    order by {{ adapter.quote(order_by) }} desc
                ) as archive_diff_rank
            from {{ relation }}
        ) as ranked
        where archive_diff_rank = 1
    {%- else -%}
        select {{ selected | join(', ') }} from {{ relation }}
    {%- endif -%}
{% endmacro %}


{% macro airbyte_archive_diff_cast(expression, data_type) %}
    {{- return(adapter.dispatch('airbyte_archive_diff_cast')(expression, data_type)) -}}
{% endmacro %}


{#- A loaded value that does not convert to the archive's type is counted as
    uncast, not as an error that stops the comparison. -#}
{% macro default__airbyte_archive_diff_cast(expression, data_type) %}
    {{- return("try_cast(" ~ expression ~ " as " ~ data_type ~ ")") -}}
{% endmacro %}


{#- StarRocks has no try_cast; its cast returns null on a value that does not convert. -#}
{% macro starrocks__airbyte_archive_diff_cast(expression, data_type) %}
    {{- return("cast(" ~ expression ~ " as " ~ data_type ~ ")") -}}
{% endmacro %}
