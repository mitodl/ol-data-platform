{#
  Bodies of the staging models that read the same Open edX table on each platform
  (MITx Online, xPRO, MITx Residential). The platforms run the same Open edX
  schema, so each platform's model is a call to one of these with its own raw
  table. A platform that differs passes an argument rather than keeping a copy.

  The config() block stays in each model, so dbt sees each model's
  materialization and unique_key where it expects them.
#}

{% macro stg_openedx_blockcompletion(raw_table) %}
with source as (
    select * from
    {{
      source('ol_warehouse_raw_data', raw_table)
    }}

    {% if is_incremental() %}
        where created >= (select max(this.blockcompletion_created_on) from {{ this }} as this)
    {% endif %}
)

--- this is needed for the initial dbt run to deduplicate the data from raw table
{{ deduplicate_raw_table(raw_table=raw_table, partition_columns = 'id') }}
, cleaned as (

    select
        id as blockcompletion_id
        , user_id
        , created as blockcompletion_created_on
        , modified as blockcompletion_updated_on
        , block_key as block_fk
        , block_type as block_category
        , completion as block_completed
        , course_key as courserun_readable_id
    from most_recent_source
)

select * from cleaned
{% endmacro %}


{#
  Args:
    raw_table: the platform's studentmodulehistoryextended raw table
    backfill_raw_table: an older raw table to union in on a full refresh only.
      MITx Residential keeps history from before the extended table in
      courseware_studentmodulehistory. Both tables belong to the same unit, so
      deduplication orders on raw_table's metadata column.
#}
{% macro stg_openedx_courseware_studentmodulehistoryextended(raw_table, backfill_raw_table=none) %}
with source as (
    select * from
    {{
      source('ol_warehouse_raw_data', raw_table)
    }}

    {% if is_incremental() %}
        where created >= (select max(this.studentmodule_created_on) from {{ this }} as this)
    {% endif %}

    {% if backfill_raw_table and not is_incremental() %}
        union all
        select * from
        {{
          source('ol_warehouse_raw_data', backfill_raw_table)
        }}
    {% endif %}
)

--- this is needed for the initial dbt run to deduplicate the data from raw table
{{ deduplicate_raw_table(raw_table=raw_table, partition_columns = 'id') }}
, cleaned as (

    select
        id as studentmodulehistoryextended_id
        , student_module_id as studentmodule_id
        , state as studentmodule_state_data
        , grade as studentmodule_problem_grade
        , max_grade as studentmodule_problem_max_grade
        , created as studentmodule_created_on
    from most_recent_source
)

select * from cleaned
{% endmacro %}


{#
  Captures the changes made to course structure by comparing each retrieval with
  the course's previous one. A retrieval with no change adds no rows; one with a
  change adds every block of the course, including the new and updated ones.

  To get the course structure at a given time, use course_id + block_id + the
  last retrieved_at.
#}
{% macro stg_openedx_course_structure(raw_table) %}
with course_block_source as (
    select * from {{ source('ol_warehouse_raw_data', raw_table) }}
)

-- Keep only retrievals whose course hash changed. The hash is compared per course, not per block, so a block
-- removed and later restored is kept in the retrieval that restores it.
, course_retrieval as (
    select * from (
        select
            course_id
            , retrieved_at
            , course_content_hash
            , lag(course_content_hash) over (
                partition by course_id
                order by retrieved_at asc nulls last, course_content_hash asc nulls last
            ) as previous_content_hash
        from (
            select distinct
                course_id
                , retrieved_at
                , course_content_hash
            from course_block_source
        ) as distinct_retrieval
    ) as ordered_retrieval
    where previous_content_hash is null or previous_content_hash != course_content_hash
)

-- The raw table can hold a block more than once in one retrieval, so only one copy is kept.
, course_block as (
    select * from (
        select
            course_block_source.*
            , row_number() over (
                partition by
                    course_block_source.course_id
                    , course_block_source.block_id
                    , course_block_source.retrieved_at
                    , course_block_source.course_content_hash
                order by course_block_source.block_content_hash asc nulls last, course_block_source.block_index asc nulls last
            ) as block_copy_number
        from course_block_source
        where (course_block_source.course_id, course_block_source.retrieved_at, course_block_source.course_content_hash) in (
            select course_retrieval.course_id, course_retrieval.retrieved_at, course_retrieval.course_content_hash
            from course_retrieval
        )
    ) as retrieved_block
    where block_copy_number = 1
)

, cleaned as (
    select
        course_id as courserun_readable_id
        , course_title as courserun_title
        , block_index as coursestructure_block_index
        , block_id as coursestructure_block_id
        , block_parent as coursestructure_parent_block_id
        , block_type as coursestructure_block_category
        , block_title as coursestructure_block_title
        , course_content_hash as coursestructure_content_hash
        , block_content_hash as coursestructure_block_content_hash
        , {{ json_extract_value('block_details', "'$.metadata'") }} as coursestructure_block_metadata
        , {{ cast_timestamp_to_iso8601('course_start') }} as courserun_start_on
        , {{ cast_timestamp_to_iso8601('retrieved_at') }} as coursestructure_retrieved_at
    from course_block
)

select * from cleaned
{% endmacro %}


{#
  MITx Residential's auth_user model is not a call to this: it names the id
  user_id and carries the learner's name and dates as well.
#}
{% macro stg_openedx_auth_user(raw_table) %}
with source as (
    select * from {{ source('ol_warehouse_raw_data', raw_table) }}
)

, cleaned as (

    select
        id as openedx_user_id
        , username as user_username
        , email as user_email
        , is_active as user_is_active
        , is_staff as user_is_staff
        , is_superuser as user_is_superuser
    from source
)

select * from cleaned
{% endmacro %}


{#
  Args:
    raw_table: the platform's courseware_studentmodule raw table
    user_id_column: the name for student_id. MITx Residential's models call
      the Open edX user id user_id; the other platforms call it openedx_user_id.
#}
{% macro stg_openedx_courseware_studentmodule(raw_table, user_id_column='openedx_user_id') %}
with source as (
    select * from {{ source('ol_warehouse_raw_data', raw_table) }}
)

{{ deduplicate_raw_table(order_by='modified' , partition_columns = 'course_id, module_id, student_id') }}
, cleaned as (

    select
        id as studentmodule_id
        , course_id as courserun_readable_id
        , module_id as coursestructure_block_id
        , module_type as coursestructure_block_category
        , student_id as {{ user_id_column }}
        , state as studentmodule_state_data
        , grade as studentmodule_problem_grade
        , max_grade as studentmodule_problem_max_grade
        , {{ cast_timestamp_to_iso8601('created') }} as studentmodule_created_on
        , {{ cast_timestamp_to_iso8601('modified') }} as studentmodule_updated_on
    from most_recent_source
)

select * from cleaned
{% endmacro %}


{% macro stg_openedx_edxval_video(raw_table) %}
with source as (
    select * from {{ source('ol_warehouse_raw_data', raw_table) }}
)

, cleaned as (

    select
        id as video_id
        , edx_video_id as video_edx_uuid
        , client_video_id as video_client_id
        , status as video_status
        , duration as video_duration
        , {{ cast_timestamp_to_iso8601('created') }} as video_created_on

    from source
)

select * from cleaned
{% endmacro %}


{% macro stg_openedx_edxval_coursevideo(raw_table) %}
with source as (
    select * from {{ source('ol_warehouse_raw_data', raw_table) }}
)

, cleaned as (

    select
        id as coursevideo_id
        , course_id as courserun_readable_id
        , video_id
        , is_hidden as coursevideo_is_hidden

    from source
)

select * from cleaned
{% endmacro %}


{#
  Args:
    raw_table: the platform's student_courseaccessrole raw table
    user_id_column: the name for user_id, as in stg_openedx_courseware_studentmodule
    canonical_org: the platform's own org, written in its canonical case
      (e.g. 'MITxT'). Rows whose org matches it in any case get this spelling;
      other orgs pass through. none leaves every org as stored.
#}
{% macro stg_openedx_courseaccessrole(raw_table, user_id_column='openedx_user_id', canonical_org=none) %}
with source as (
    select * from {{ source('ol_warehouse_raw_data', raw_table) }}
)

, cleaned as (
    select
        id as courseaccessrole_id
        , course_id as courserun_readable_id
        , user_id as {{ user_id_column }}
        , role as courseaccess_role
        {% if canonical_org -%}
        , if(lower(org) = '{{ canonical_org | lower }}', '{{ canonical_org }}', org) as organization
        {%- else -%}
        , org as organization
        {%- endif %}
    from source
)

select * from cleaned
{% endmacro %}
