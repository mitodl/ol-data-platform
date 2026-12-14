{#
    insert_then_delete: delete+insert in the other order, for incremental models
    whose build merges its batch with the stored rows for the same keys.

    delete+insert commits the DELETE and the INSERT separately on every engine,
    so a failed INSERT leaves the batch's keys deleted. A model that rebuilds
    each key from raw gets them back on the next run. A model that merges with
    its stored rows (stg__edxorg__s3__courseware_studentmodule,
    stg__edxorg__s3__program_learner_report) does not, because the next run's
    merge reads stored rows that are gone.

    This strategy inserts the batch first and then deletes the batch keys' older
    rows, so a failure between the two leaves a key with two rows rather than
    none. Telling the new row from the old one needs a value that differs on
    every build: the model selects dbt_build_version() (the invocation's start
    time, which sorts as text) into the column its `build_version_column` config
    names. A load id would not do, because a build that reads no new load stores
    the same load id as the build before it.

    The next build cleans up after a failed one. It deletes the older rows of its
    own batch keys and of every key the previous build wrote, so the keys of a
    build that failed before its DELETE lose their older rows even when the next
    batch does not read them again. Until then the model's merge has to tolerate
    two stored rows per key and prefer the one with the higher build version.
    Only the previous build's keys are cleaned, so when several builds in a row
    fail between INSERT and DELETE (the DELETE is the longest statement, so a
    timeout there repeats), every one but the last leaves its keys that later
    batches don't read again duplicated. The merge still reads the right row;
    the model's uniqueness test reports the duplicates, and a --full-refresh
    clears them.

    Readers between the two statements see the batch keys twice, where
    delete+insert showed them missing. dbt builds a model's children after both
    statements finish.

    The keys to clean are staged in a `<model>__dbt_supersede` table rather than
    read from the target in the DELETE, because StarRocks may not show the
    INSERT's rows to the next statement (dbt-starrocks#125), and the DELETE then
    matches against a table this build created.

    Set the var `insert_then_delete_fail_after_insert` to a model name to stop
    that model's build after its INSERT, to test the recovery.
#}
{%- macro dbt_build_version_text() -%}
    {%- do return(run_started_at.strftime("%Y-%m-%dT%H:%M:%S.%fZ")) -%}
{%- endmacro -%}

{%- macro dbt_build_version() -%}
    '{{ dbt_build_version_text() }}'
{%- endmacro -%}

{%- macro get_incremental_insert_then_delete_sql(arg_dict) -%}
    {%- set target = arg_dict["target_relation"] -%}
    {%- set source = arg_dict["temp_relation"] -%}
    {%- set dest_cols_csv = get_quoted_csv(arg_dict["dest_columns"] | map(attribute="name")) -%}
    {%- set unique_key = config.require('unique_key') -%}
    {%- set unique_keys = [unique_key] if unique_key is string else unique_key -%}
    {%- set version_column = config.require('build_version_column') -%}
    {%- if arg_dict["incremental_predicates"] -%}
        {{ exceptions.raise_compiler_error("insert_then_delete does not support incremental_predicates.") }}
    {%- endif -%}

    {%- set insert_sql -%}
        insert into {{ target }} ({{ dest_cols_csv }})
        select {{ dest_cols_csv }}
        from {{ source }}
    {%- endset -%}

    {#-- As in starrocks_delete_insert, an empty batch replaces nothing. The
         previous build's cleanup then waits for the next non-empty batch, which
         still finds that build's rows as the newest version. --#}
    {%- set batch_rows = run_query("select count(*) from " ~ source).columns[0].values()[0] -%}
    {%- if batch_rows == 0 -%}
        {{- insert_sql -}}
    {%- else -%}
        {%- set previous_version = run_query(
            "select max(" ~ version_column ~ ") from " ~ target
        ).columns[0].values()[0] -%}
        {#-- An invocation that started before the one that last wrote this model
             would delete its own new rows for that build's keys. --#}
        {%- if previous_version is not none
            and dbt_build_version_text() <= previous_version -%}
            {{ exceptions.raise_compiler_error(
                this ~ " was last built by an invocation that started at " ~ previous_version
                ~ ", after this one; rerun it."
            ) }}
        {%- endif -%}
        {%- set supersede = target.incorporate(path={"identifier": target.identifier ~ "__dbt_supersede"}) -%}
        {%- set key_csv = unique_keys | join(', ') -%}
        {%- set supersede_sql -%}
            select {{ key_csv }}, {{ dbt_build_version() }} as keep_from
            from {{ source }}
            {%- if previous_version is not none %}
            union all
            select {{ key_csv }}, '{{ previous_version }}' as keep_from
            from {{ target }}
            where {{ version_column }} = '{{ previous_version }}'
            {%- endif %}
        {%- endset -%}

        {%- do drop_relation_if_exists(supersede) -%}
        {%- call statement('create_supersede') -%}
            {#-- dbt-starrocks' create_table_as takes the OLAP-table path unless
                 told the relation is in an external catalog, as the project's
                 incremental materialization does for its temp relation. --#}
            {%- if adapter.type() == 'starrocks' -%}
                {{ starrocks__create_table_as(False, supersede, supersede_sql, target.database != 'default_catalog') }}
            {%- else -%}
                {{ create_table_as(False, supersede, supersede_sql) }}
            {%- endif -%}
        {%- endcall -%}

        {%- call statement('insert_batch') -%}
            {{ insert_sql }}
        {%- endcall -%}

        {%- if var('insert_then_delete_fail_after_insert', none) == model.name -%}
            {{ exceptions.raise_compiler_error(
                "insert_then_delete_fail_after_insert: stopping " ~ model.name ~ " after its INSERT."
            ) }}
        {%- endif -%}

        {%- call statement('delete_superseded') -%}
            delete from {{ target }}
            where exists (
                select 1
                from {{ supersede }} as dbt_internal_supersede
                where
                {%- for key in unique_keys %}
                    {{ target.identifier }}.{{ key }} = dbt_internal_supersede.{{ key }} and
                {%- endfor %}
                    (
                        {{ target.identifier }}.{{ version_column }} is null
                        or {{ target.identifier }}.{{ version_column }} < dbt_internal_supersede.keep_from
                    )
            )
        {%- endcall -%}

        {%- do drop_relation_if_exists(supersede) -%}
        {#-- The materialization runs what this returns as its main statement; the
             work above is done. --#}
        select 1
    {%- endif -%}
{%- endmacro -%}
