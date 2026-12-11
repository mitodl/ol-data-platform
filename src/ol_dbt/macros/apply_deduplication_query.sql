{% macro raw_extracted_at(raw_table) %}
    {#
        Resolve the raw-metadata column a staging model orders by to pick the newest
        copy of a record key. Returns a column name, a list of them in precedence
        order, or none when the table has no such column, which means "do not
        deduplicate this table".

        A list is for tables whose models break ties on a second loader column,
        such as `_ab_source_file_last_modified` on Airbyte S3-source tables. Keeping
        that column in the inventory rather than in model SQL is what lets it
        change with the unit's loader.

        Resolved per RAW TABLE through the ingestion inventory, not per dbt source and
        not from `source.loader`. One dbt source mixes tables from units with different
        loaders -- edxorg's raw namespace alone nests three -- and `loader:` in the
        sources YAML is unreliable: `_edxorg_sources.yml` declares `loader: airbyte`
        over 18 dlt-produced tables (INGESTION_INVENTORY_SPEC.md §1.2).

        The map is generated from ingestion/inventory/ by
        `ol-dbt inventory metadata-columns --write`.
    #}
    {%- set mapping = raw_metadata_column_map() -%}
    {%- if raw_table not in mapping -%}
        {#-
            An undeclared table is a missing inventory entry, not a table without a
            metadata column. Guessing either way is what this macro exists to stop:
            defaulting to the Airbyte column is how dlt-loaded tables came to be
            deduplicated on a column they never had.
        -#}
        {{ exceptions.raise_compiler_error(
            "raw_extracted_at: '" ~ raw_table ~ "' is not declared in the ingestion inventory. "
            ~ "Add it to its (deployment, layer) unit under ingestion/inventory/units/, then run "
            ~ "`ol-dbt inventory metadata-columns --write`."
        ) }}
    {%- endif -%}
    {%- set lake_overrides = raw_metadata_column_lake_overrides().get(raw_data_lake(), {}) -%}
    {%- if raw_table in lake_overrides -%}
        {%- do return(lake_overrides[raw_table]) -%}
    {%- endif -%}
    {%- do return(mapping[raw_table]) -%}
{% endmacro %}


{% macro raw_data_lake() %}
    {#
        The lake whose raw tables this build reads: `qa` for a target on
        ol_data_lake_qa, and so on. Trino lake targets name the catalog in
        `database`, StarRocks lake targets in `catalog`. Every other target
        (the DuckDB ones and StarRocks default_catalog) reads production raw or
        none at all.
    #}
    {%- set catalog = target.catalog if target.type == 'starrocks' else target.database -%}
    {%- if catalog is string and catalog.startswith('ol_data_lake_') -%}
        {%- do return(catalog[('ol_data_lake_' | length):]) -%}
    {%- endif -%}
    {%- do return('production') -%}
{% endmacro %}


{% macro deduplicate_raw_table(raw_table=none, order_by=none, partition_columns='id', first_by=none, then_by=none, source_cte='source', snapshot_by=none, method='window', columns=none) %}
    {#
        Collapse duplicate raw rows to the most recent copy per record key, emitting a
        `most_recent_<source_cte>` CTE (`most_recent_source` by default) for the model
        to select from.

        Pass `raw_table` and the ordering column is resolved from the inventory. Pass
        `order_by` to override it, which is what the models ordering by a business
        column (modified, updated_on, systemmodstamp, ...) already do -- those are
        loader-agnostic and need no inventory entry.

        `then_by` appends a business-column tie-breaker after the resolved ordering,
        or a list of them, so a model can keep one without naming the loader's
        columns itself.
        `first_by` prepends one instead, for a model whose primary ordering is a
        business column (updated_on) with the loader column only breaking ties.
        When the resolved column is none, `first_by` does not force a dedup: the
        pass-through below still applies.

        `source_cte` names the CTE to read, for a model that deduplicates more than
        one raw table.

        `snapshot_by` first keeps only the rows carrying the newest value of the
        leading resolved column within each `snapshot_by` partition, so a table
        whose leading column is its source file's mtime is cut to the newest file
        per partition before rows are deduplicated. A record absent from that file
        is dropped, where plain dedup would keep its copy from an older file.

        Where the resolved column is none, this emits a PASS-THROUGH: the raw table
        carries no metadata column, so there is nothing to order by and nothing to
        deduplicate. That is the correct result for dlt-loaded units rather than a
        degraded one -- dlt's `merge` disposition dedups on the primary key within a
        load, and `replace` leaves one row per key by construction. The dedup step
        exists for Airbyte's "Incremental Sync - Append" mode.

        `method='aggregate'` keeps the same row per key with a GROUP BY instead of
        the row_number() window, for the raw tables too big to rebuild from with
        the window on StarRocks. The window sorts every raw row, and StarRocks
        spills that sort in full; the aggregate holds one row per key. Each row is
        packed into a ROW and the newest is kept with max_by, so a key's columns
        always come from one raw row. A key whose ordering values are all null
        keeps an arbitrary row, as the window does. An ordering of more than one
        column becomes one aggregation per column, from the last tie-breaker to
        the leading column, because StarRocks' max_by only orders by a scalar.
        Ties on the whole ordering pick an arbitrary row, as the window does. The
        output has the source's columns and no row_num.
        The aggregate needs the source CTE's column list: `columns`, or by default
        the columns of `raw_table`'s relation, for a `source_cte` that selects
        `*` from it. On a DuckDB target with no relation to read (sqlfluff's
        in-memory target, a unit test without the override) it falls back to the
        window, which keeps the same rows; on Trino or StarRocks it raises, since
        there the window is what can't finish. `snapshot_by` is not supported
        with it.

        There is deliberately no default ordering column. The old default was
        `_airbyte_extracted_at`, which is how a model could acquire a dependency on
        Airbyte's metadata without anyone writing it down -- and keep it silently after
        the source moved to dlt.
    #}
    {%- if order_by is none and raw_table is none -%}
        {{ exceptions.raise_compiler_error(
            "deduplicate_raw_table requires either raw_table (resolve the ordering column "
            ~ "from the inventory) or an explicit order_by (a business column)."
        ) }}
    {%- endif -%}
    {%- if order_by is not none and first_by is not none -%}
        {{ exceptions.raise_compiler_error(
            "deduplicate_raw_table: first_by prepends to the inventory-resolved ordering; "
            ~ "with an explicit order_by, put the column in order_by instead."
        ) }}
    {%- endif -%}

    {%- set resolved = order_by if order_by is not none else raw_extracted_at(raw_table) -%}

    {%- if resolved is none %}
    , most_recent_{{ source_cte }} as (
        select * from {{ source_cte }}
    )
    {%- else %}
    {%- set resolved_columns = [resolved] if resolved is string else resolved %}
    {%- set tie_breakers = ([] if then_by is none else ([then_by] if then_by is string else then_by)) %}
    {%- set ordering = ([first_by] if first_by is not none else []) + resolved_columns + tie_breakers %}
    {%- set dedup_input = source_cte ~ '_snapshot' if snapshot_by is not none else source_cte %}
    {%- if method == 'aggregate' and columns is none and raw_table is not none %}
    {%- set columns = deduplicate_source_columns(raw_table) %}
    {%- if not columns and execute and target.type != 'duckdb' %}
    {{ exceptions.raise_compiler_error(
        "deduplicate_raw_table: found no columns for raw table '" ~ raw_table ~ "' on " ~ target.name
        ~ ". The window method would rebuild it, but with the full sort method='aggregate' avoids."
    ) }}
    {%- elif not columns %}
    {%- do log("deduplicate_raw_table: no columns found for " ~ raw_table ~ ", deduplicating with the window method.", info=execute) %}
    {%- set method = 'window' %}
    {%- endif %}
    {%- endif %}
    {%- if method == 'aggregate' and snapshot_by is not none %}
    {{ exceptions.raise_compiler_error("deduplicate_raw_table: snapshot_by is not supported with method='aggregate'.") }}
    {%- elif method == 'aggregate' %}
    {{ deduplicate_by_aggregate(raw_table, partition_columns, ordering, source_cte, columns) }}
    {%- elif method != 'window' %}
    {{ exceptions.raise_compiler_error("deduplicate_raw_table: method must be 'window' or 'aggregate', not '" ~ method ~ "'.") }}
    {%- else %}
    {%- if snapshot_by is not none %}
    , {{ source_cte }}_snapshot_ranked as (
        select
            *
            , dense_rank() over (
                partition by {{ snapshot_by }}
                order by {{ resolved_columns[0] }} desc nulls last
            ) as snapshot_rank
        from {{ source_cte }}
    )
    , {{ source_cte }}_snapshot as (
        select * from {{ source_cte }}_snapshot_ranked
        where snapshot_rank = 1
    )
    {%- endif %}
    , {{ source_cte }}_sorted as (
        select
            *
            {#-
                NULLS LAST is explicit rather than inherited. Trino documents
                NULLS LAST as its default in both directions, but this ordering
                has to survive the StarRocks migration, and the case it protects
                is real: a unit that starts stamping `_dlt_load_id` leaves rows
                loaded before the flag with a null one. Nulls first would let a
                stale row win the dedup.
            -#}
            , row_number() over (
                partition by {{ partition_columns }}
                order by {% for column in ordering %}{{ column }} desc nulls last{% if not loop.last %}, {% endif %}{% endfor %}
            ) as row_num
        from {{ dedup_input }}
    )
    , most_recent_{{ source_cte }} as (
        select * from {{ source_cte }}_sorted
        where row_num = 1
    )
    {%- endif %}
    {%- endif %}
{% endmacro %}


{% macro deduplicate_by_aggregate(raw_table, partition_columns, ordering, source_cte, columns) %}
    {#- The aggregate method of deduplicate_raw_table; see its notes. -#}
    {%- if columns is none -%}
        {{ exceptions.raise_compiler_error(
            "deduplicate_raw_table: method='aggregate' needs `columns` or `raw_table` to list the source's columns."
        ) }}
    {%- endif -%}
    {%- set key_columns = [] -%}
    {%- for column in partition_columns.split(',') -%}
        {%- do key_columns.append(column | trim) -%}
    {%- endfor -%}
    {%- set key_names = key_columns | map('replace', '"', '') | map('replace', '`', '') | map('lower') | list -%}
    {#- Key columns come from the GROUP BY, so only the rest are packed. -#}
    {%- set packed_columns = [] -%}
    {%- for column in columns if column | lower not in key_names -%}
        {%- do packed_columns.append(column) -%}
    {%- endfor -%}
    {%- set packed_names = packed_columns | map('lower') | list -%}
    {%- set key_list = key_columns | join(', ') %}
    , {{ source_cte }}_packed as (
        select
            {{ key_list }}
            {%- for column in ordering %}
            , {{ column }} as dedup_order_{{ loop.index }}
            {%- endfor %}
            , row({% for column in packed_columns %}{{ adapter.quote(column) }}{% if not loop.last %}, {% endif %}{% endfor %}) as dedup_row
        from {{ source_cte }}
    )
    {%- set previous = namespace(cte=source_cte ~ '_packed') %}
    {%- for level in range(ordering | length, 0, -1) %}
    {%- set carried = range(1, level) | list %}
    , {{ source_cte }}_dedup_{{ level }} as (
        select
            {{ key_list }}
            {%- for index in carried %}
            , dedup_order_{{ index }}
            {%- endfor %}
            , coalesce(max_by(dedup_row, dedup_order_{{ level }}), any_value(dedup_row)) as dedup_row
        from {{ previous.cte }}
        group by {{ key_list }}{% for index in carried %}, dedup_order_{{ index }}{% endfor %}
    )
    {%- set previous.cte = source_cte ~ '_dedup_' ~ level %}
    {%- endfor %}
    , most_recent_{{ source_cte }} as (
        select
        {%- for column in columns %}
            {%- if column | lower in key_names %}
            {{ adapter.quote(column) }}
            {%- else %}
            {{ dedup_row_field('dedup_row', packed_names.index(column | lower) + 1) }} as {{ adapter.quote(column) }}
            {%- endif %}{% if not loop.last %},{% endif %}
        {%- endfor %}
        from {{ previous.cte }}
    )
{% endmacro %}


{% macro deduplicate_source_columns(raw_table) %}
    {#-
        The raw table's columns, in order. Its own macro so a unit test can
        override it: there source() names the fixture CTE, which has no relation
        to read columns from.
    -#}
    {%- do return(adapter.get_columns_in_relation(source('ol_warehouse_raw_data', raw_table)) | map(attribute='name') | list) -%}
{% endmacro %}


{% macro dedup_row_field(row_expression, position) %}
    {{- return(adapter.dispatch('dedup_row_field')(row_expression, position)) -}}
{% endmacro %}

{#- Trino and DuckDB read an anonymous ROW's fields by 1-based subscript. -#}
{% macro default__dedup_row_field(row_expression, position) -%}
    {{ row_expression }}[{{ position }}]
{%- endmacro %}

{#- StarRocks names an anonymous ROW's fields col1, col2, ... -#}
{% macro starrocks__dedup_row_field(row_expression, position) -%}
    {{ row_expression }}.col{{ position }}
{%- endmacro %}
