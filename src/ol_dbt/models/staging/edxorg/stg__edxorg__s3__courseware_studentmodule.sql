{#-
  Incremental because the raw table appends every weekly export: 13.8B rows
  for 621M keys (2026-12). A full rebuild on StarRocks spills to S3 and runs
  past insert_timeout. An incremental build reads only the loads since the last
  one, about 82M rows per export.

  Each key the batch reads is written with whichever of the batch row and the
  stored row comes from the newer export file. The dlt backfill loads the
  landing zone in no particular order, so a later load can carry an older
  export. Writing the stored row back, not leaving the key out, stores the
  batch's load id even when every batch row loses, so the next build does not
  read that load again.

  The insert_then_delete strategy writes the batch before deleting the keys'
  older rows, so a build that fails between the two leaves a key with two
  stored rows, not none, and the merge reads the one with the newest build
  version.
-#}
{{ config(
    materialized="incremental",
    unique_key=['courserun_readable_id', 'user_id', 'coursestructure_block_id'],
    incremental_strategy='insert_then_delete',
    build_version_column='studentmodule_build_version',
    on_schema_change='append_new_columns',
    views_enabled=false
) }}

{%- set stored_load_id = stored_dlt_load_id('studentmodule_load_id') %}

with source as (
    select * from {{ source('ol_warehouse_raw_data', 'raw__edxorg__s3__tables__courseware_studentmodule') }}
    where {{ dlt_load_id_window(
        stored_load_id,
        raw_relation=source('ol_warehouse_raw_data', 'raw__edxorg__s3__tables__courseware_studentmodule')
    ) }}
)

{{ deduplicate_raw_table(raw_table='raw__edxorg__s3__tables__courseware_studentmodule', partition_columns = 'course_id, student_id, module_id') }}
-- The newest load this build read, stored on every row it writes as the next build's
-- watermark. A row's own load id would not move it for a load whose rows all lose.
, batch_load as (
    select max(_dlt_load_id) as batch_load_id from source
)

, cleaned as (

    select
        cast(id as bigint) as studentmodule_id
        , course_id as courserun_readable_id
        , module_id as coursestructure_block_id
        -- The edX export leaves module_type blank on 2.9M of 61.4M raw rows (2026-09-22), nearly
        -- all library_content. Every one measured had a block-v1 id whose type@ segment names
        -- the type.
        , coalesce(
            nullif(module_type, ''), {{ regexp_extract_or_null('module_id', "'type@([^+]+)'", 1) }}
        ) as coursestructure_block_category
        , cast(student_id as integer) as user_id
        , state as studentmodule_state_data
        , {{ try_cast('grade', 'double') }} as studentmodule_problem_grade
        , {{ try_cast('max_grade', 'double') }} as studentmodule_problem_max_grade
        , {{ cast_timestamp_to_iso8601(date_parse("created", "'%Y-%m-%d %H:%i:%s'")) }} as studentmodule_created_on
        , {{ cast_timestamp_to_iso8601(date_parse("modified", "'%Y-%m-%d %H:%i:%s'")) }} as studentmodule_updated_on
        , _file_modified_at as studentmodule_source_file_modified_at
    from most_recent_source
)

, cleaned_with_load as (
    select
        cleaned.*
        , batch_load.batch_load_id as studentmodule_load_id
        , {{ dbt_build_version() }} as studentmodule_build_version
    from cleaned
    cross join batch_load
)

{% if stored_load_id is not none %}
{%- set stored_has_build_version = stored_column_exists('studentmodule_build_version') %}
{%- set row_columns = [
    'studentmodule_id', 'courserun_readable_id', 'coursestructure_block_id', 'coursestructure_block_category'
    , 'user_id', 'studentmodule_state_data', 'studentmodule_problem_grade', 'studentmodule_problem_max_grade'
    , 'studentmodule_created_on', 'studentmodule_updated_on', 'studentmodule_source_file_modified_at'
] %}
, compared as (
    select
        cleaned_with_load.*
        -- The same order the dedup uses, newest file first and nulls last.
        , coalesce(
            stored.studentmodule_source_file_modified_at is null
            or cleaned_with_load.studentmodule_source_file_modified_at
            >= stored.studentmodule_source_file_modified_at
            , false
        ) as batch_row_wins
        {%- for column in row_columns %}
        , stored.{{ column }} as stored_{{ column }}
        {%- endfor %}
        {%- if not stored_has_build_version %}
        -- A table from before insert_then_delete has one row per key.
        , 1 as stored_rank
        {%- else %}
        -- A build that failed after its INSERT leaves a key two stored rows; the newer
        -- build's row already merged the older one.
        , row_number() over (
            partition by
                cleaned_with_load.courserun_readable_id
                , cleaned_with_load.user_id
                , cleaned_with_load.coursestructure_block_id
            order by stored.studentmodule_build_version desc nulls last
        ) as stored_rank
        {%- endif %}
    from cleaned_with_load
    left join {{ this }} as stored
        on
            cleaned_with_load.courserun_readable_id = stored.courserun_readable_id
            and cleaned_with_load.user_id = stored.user_id
            and cleaned_with_load.coursestructure_block_id = stored.coursestructure_block_id
)

select
    {%- for column in row_columns %}
    {{ ',' if not loop.first }} case when batch_row_wins then {{ column }} else stored_{{ column }} end as {{ column }}
    {%- endfor %}
    , studentmodule_load_id
    , studentmodule_build_version
from compared
where stored_rank = 1
{% else %}
select * from cleaned_with_load
{% endif %}
