{% macro stored_dlt_load_id(stored_column) %}
    {#-
        The newest dlt load id an incremental model has already stored in
        `stored_column`, or none when the model should read all of its raw table:
        not an incremental run, a table built before the column existed, or an
        empty table.

        A model whose batch rows can lose to stored ones should store the newest
        load id its build read on every row it writes, not each row's own: a load
        whose rows all lose would otherwise never move the watermark, and every
        later build would read it again.

        A model built as a plain table before it turned incremental lacks the
        column, so its first incremental run reads everything and delete+insert
        replaces every key, which is what a --full-refresh would build.
    -#}
    {%- if not stored_column_exists(stored_column) -%}
        {%- do return(none) -%}
    {%- endif -%}
    {%- do return(run_query('select max(' ~ stored_column ~ ') from ' ~ this).columns[0].values()[0]) -%}
{% endmacro %}


{% macro stored_column_exists(stored_column) %}
    {#-
        Whether an incremental run's stored table already has `stored_column`.
        The temp table is built from the model SQL before on_schema_change adds a
        new column, so a model that reads a column it just added from {{ this }}
        checks here first. Unit tests override this macro, because `this` is
        not a relation there.
    -#}
    {%- do return(
        is_incremental()
        and stored_column in (adapter.get_columns_in_relation(this) | map(attribute='name') | map('lower') | list)
    ) -%}
{% endmacro %}


{% macro dlt_load_id_window(stored_load_id, load_column='_dlt_load_id') %}
    {#-
        The raw rows an incremental build reads, as a predicate on the dlt load id:
        loads at or after `stored_load_id` less the 3-hour lookback in
        dlt_load_id_floor, and, when the `raw_load_id_before` var is set, loads
        before it. `true` when neither applies.

        Both bounds are literals, so Iceberg can skip every raw file outside them.

        The vars are for a first build too large for one query, e.g. on StarRocks,
        where a full rebuild of a multi-billion-row raw table spills to S3 and runs
        past insert_timeout. Build the loads before a bound, then each later range
        until the last run drops the vars:

            --vars '{raw_load_id_before: "1793120000"}'
            --vars '{raw_load_id_from: "1793120000", raw_load_id_before: "1793121000"}'

        `raw_load_id_from` replaces the stored-load-id bound. A backfill loads a
        file every minute or so, so the 3-hour lookback would re-read hundreds of
        millions of rows on every chunk. It has no lookback, so chunk only over
        loads that have finished: one still committing below a chunk's start is
        never read.
    -#}
    {%- set conditions = [] -%}
    {%- set after = var('raw_load_id_from', none) -%}
    {%- set before = var('raw_load_id_before', none) -%}
    {%- for name, value in [('raw_load_id_from', after), ('raw_load_id_before', before)] -%}
        {%- if value is not none and not modules.re.fullmatch('[0-9]{10}(\\.[0-9]+)?', value | string) -%}
            {{ exceptions.raise_compiler_error(
                name ~ " must be a dlt load id (a unix timestamp such as 1790500000), got: " ~ value
            ) }}
        {%- endif -%}
    {%- endfor -%}
    {%- if execute and after is not none and stored_load_id is none -%}
        {#- With no stored load id (a first build, a --full-refresh, an empty table
            or one built before the column existed), a build from `after` leaves
            every earlier load out and skips the merge with stored rows, and later
            builds start after it, so nothing would read those loads again. -#}
        {{ exceptions.raise_compiler_error(
            "raw_load_id_from requires an existing table with a stored load id. "
            ~ "Build the first chunk with raw_load_id_before alone."
        ) }}
    {%- endif -%}
    {%- if after is not none and before is not none and (after | float) >= (before | float) -%}
        {{ exceptions.raise_compiler_error(
            "raw_load_id_from (" ~ after ~ ") must be below raw_load_id_before (" ~ before ~ ")."
        ) }}
    {%- endif -%}
    {%- if after is not none -%}
        {%- do conditions.append(load_column ~ " >= '" ~ after ~ "'") -%}
    {%- elif stored_load_id is not none -%}
        {%- do conditions.append(load_column ~ " >= '" ~ dlt_load_id_floor(stored_load_id) ~ "'") -%}
    {%- endif -%}
    {%- if before is not none -%}
        {%- do conditions.append(load_column ~ " < '" ~ before ~ "'") -%}
    {%- endif -%}
    {{- conditions | join(' and ') if conditions else 'true' -}}
{% endmacro %}
