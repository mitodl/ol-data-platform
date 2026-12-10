{% macro stored_dlt_load_id(stored_column) %}
    {#-
        The newest dlt load id an incremental model has already stored in
        `stored_column`, or none when the model should read all of its raw table:
        not an incremental run, a table built before the column existed, or an
        empty table.

        A model built as a plain table before it turned incremental lacks the
        column, so its first incremental run reads everything and delete+insert
        replaces every key, which is what a --full-refresh would build.
    -#}
    {%- if not is_incremental() -%}
        {%- do return(none) -%}
    {%- endif -%}
    {%- if stored_column not in (adapter.get_columns_in_relation(this) | map(attribute='name') | map('lower') | list) -%}
        {%- do return(none) -%}
    {%- endif -%}
    {%- do return(run_query('select max(' ~ stored_column ~ ') from ' ~ this).columns[0].values()[0]) -%}
{% endmacro %}


{% macro dlt_load_id_window(stored_load_id, load_column='_dlt_load_id') %}
    {#-
        The raw rows an incremental build reads, as a predicate on the dlt load id:
        loads at or after `stored_load_id` less the 3-hour lookback in
        dlt_load_id_floor, and, when the `raw_load_id_before` var is set, loads
        before it. `true` when neither applies.

        Both bounds are literals, so Iceberg can skip every raw file outside them.

        `raw_load_id_before` is for a first build too large for one query, e.g. on
        StarRocks, where a full rebuild of a multi-billion-row raw table spills to
        S3 and runs past insert_timeout. Build with a bound, then run again with
        later bounds until the last run drops the var:

            ol-dbt starrocks build ... --select <model> --vars '{raw_load_id_before: "1790500000"}'

        Each run reads from the stored load id less the lookback, so the chunks
        overlap a little and need not line up.
    -#}
    {%- set conditions = [] -%}
    {%- if stored_load_id is not none -%}
        {%- do conditions.append(load_column ~ " >= '" ~ dlt_load_id_floor(stored_load_id) ~ "'") -%}
    {%- endif -%}
    {%- set before = var('raw_load_id_before', none) -%}
    {%- if before is not none -%}
        {%- if not modules.re.fullmatch('[0-9]{10}(\\.[0-9]+)?', before | string) -%}
            {{ exceptions.raise_compiler_error(
                "raw_load_id_before must be a dlt load id (a unix timestamp such as 1790500000), got: " ~ before
            ) }}
        {%- endif -%}
        {%- do conditions.append(load_column ~ " < '" ~ before ~ "'") -%}
    {%- endif -%}
    {{- conditions | join(' and ') if conditions else 'true' -}}
{% endmacro %}
