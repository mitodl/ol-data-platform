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

  The studentmodulehistory_reprocess_* vars rebuild the model from raw in id
  ranges (studentmodulehistory_reprocess_range).
#}
{% macro stg_openedx_courseware_studentmodulehistoryextended(raw_table, backfill_raw_table=none) %}
{%- set reprocess_range = studentmodulehistory_reprocess_range() -%}
with source as (
    select * from
    {{
      source('ol_warehouse_raw_data', raw_table)
    }}

    {% if reprocess_range is not none %}
        where {{ reprocess_range }}
    {% elif is_incremental() %}
        where created >= (select max(this.studentmodule_created_on) from {{ this }} as this)
    {% endif %}

    {% if backfill_raw_table and (reprocess_range is not none or not is_incremental()) %}
        union all
        select * from
        {{
          source('ol_warehouse_raw_data', backfill_raw_table)
        }}
        {% if reprocess_range is not none %}
            where {{ reprocess_range }}
        {% endif %}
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


{% macro studentmodulehistory_reprocess_range() %}
    {#-
        The raw rows a studentmodulehistoryextended build reads when the
        studentmodulehistory_reprocess_from_id / _before_id vars are set, as a
        predicate on the raw `id`, or none when neither is set.

        `id` is the model's unique_key and the column it deduplicates on, so an id
        range holds every copy of the keys it reads, from both raw tables, and
        builds over disjoint ranges are independent: each one's delete+insert
        touches only its own keys, so a failed range after the first can be built
        again on its own. A range reads the backfill table too (MITx Residential's
        courseware_studentmodulehistory), which an incremental build otherwise
        skips. The first range is a --full-refresh with an upper bound only, so
        rerunning it drops the later ones:

            --full-refresh --vars '{studentmodulehistory_reprocess_before_id: 100000000}'
            --vars '{studentmodulehistory_reprocess_from_id: 100000000, studentmodulehistory_reprocess_before_id: 200000000}'
            ...
            --vars '{studentmodulehistory_reprocess_from_id: 900000000}'

        then a build with no vars, which returns to the model's watermark on
        `created`. The loader appends these tables on an `id` cursor
        (ingestion/inventory/units/*__mysql.yml), so the last range (lower bound
        only) reads every row loaded up to then, and each sync's files cover a
        narrow id range that the bounds can skip.
    -#}
    {%- set after = var('studentmodulehistory_reprocess_from_id', none) -%}
    {%- set before = var('studentmodulehistory_reprocess_before_id', none) -%}
    {%- if after is none and before is none -%}
        {%- do return(none) -%}
    {%- endif -%}
    {%- for name, value in [
        ('studentmodulehistory_reprocess_from_id', after), ('studentmodulehistory_reprocess_before_id', before)
    ] -%}
        {%- if value is not none and not modules.re.fullmatch('[0-9]+', value | string) -%}
            {{ exceptions.raise_compiler_error(name ~ " must be a non-negative integer id, got: " ~ value) }}
        {%- endif -%}
    {%- endfor -%}
    {%- if after is not none and before is not none and (after | int) >= (before | int) -%}
        {{ exceptions.raise_compiler_error(
            "studentmodulehistory_reprocess_from_id (" ~ after ~ ") must be below "
            ~ "studentmodulehistory_reprocess_before_id (" ~ before ~ ")."
        ) }}
    {%- endif -%}
    {%- if execute and after is not none and not is_incremental() -%}
        {{ exceptions.raise_compiler_error(
            "studentmodulehistory_reprocess_from_id requires an existing table. "
            ~ "Build the first range with studentmodulehistory_reprocess_before_id alone."
        ) }}
    {%- endif -%}
    {%- if execute and after is none and is_incremental() -%}
        {{ exceptions.raise_compiler_error(
            "studentmodulehistory_reprocess_before_id on an existing table needs "
            ~ "studentmodulehistory_reprocess_from_id. Use it alone only with --full-refresh, for the first range."
        ) }}
    {%- endif -%}
    {%- set conditions = [] -%}
    {%- if after is not none -%}
        {%- do conditions.append('id >= ' ~ (after | int)) -%}
    {%- endif -%}
    {%- if before is not none -%}
        {%- do conditions.append('id < ' ~ (before | int)) -%}
    {%- endif -%}
    {%- do return(conditions | join(' and ')) -%}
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


{#
  The learner events in a platform's tracking log, one row per event. edX.org's
  model is not a call to this: it reads a frozen Airbyte table, with an
  event-time watermark and its own dedup ordering.

  Args:
    raw_table: the platform's dlt-loaded tracking-log raw table
    user_id_column: the name for the Open edX user id, as in
      stg_openedx_courseware_studentmodule
    api_enrollments: also keep enrollment events with an empty username, which
      carry the learner only in event.user_id. MITx Online enrolls learners
      through the edX API. An incremental build also loads the ones from before
      the model kept them, in a separate scan.
    event_type_from_name: write coalesce(name, event_type) to
      useractivity_event_type, with no useractivity_event_name. MITx
      Residential's models read it that way.
#}
{% macro stg_openedx_tracking_logs_user_activity(
    raw_table
    , user_id_column='openedx_user_id'
    , api_enrollments=false
    , event_type_from_name=false
) %}
with source as (
    select * from {{ source('ol_warehouse_raw_data', raw_table) }}
    where
        {% if api_enrollments -%}
        (
            (username != '' and {{ json_query_string('context', "'$.user_id'") }} != 'null')
            or (username = '' and event_type like 'edx.course.enrollment.%')
        )
        {%- else -%}
        username != ''
        and {{ json_query_string('context', "'$.user_id'") }} is not null
        {%- endif %}
        and {{ json_query_string('event', "'$.exception'") }} is null

    {% set reprocess_range = tracking_log_reprocess_range('_dlt_load_id') %}
    {% if is_incremental() %}
        and {{ tracking_log_load_watermark() }}

        {#- A reprocess range already reads its range's enrollment events in the
            filter above. -#}
        {% if api_enrollments and reprocess_range is none %}
        -- a separate scan with a literal bound is fast; an "or" in the filter above made each run 4x slower
        {% set api_enrollment_start = run_query(
            "select coalesce(min(useractivity_timestamp), '9999') from " ~ this ~ " where user_username = ''"
        ).columns[0].values()[0] %}
        union all
        select * from {{ source('ol_warehouse_raw_data', raw_table) }}
        where
            username = '' and event_type like 'edx.course.enrollment.%'
            and {{ json_query_string('event', "'$.exception'") }} is null
            and {{ adapter.quote('time') }} < '{{ api_enrollment_start }}'
        {% endif %}
    {% elif reprocess_range is not none %}
        and {{ reprocess_range }}
    {% endif %}
)

{{ deduplicate_raw_table(
    raw_table=raw_table
    , partition_columns = 'username, context, event_source, event_type, event, ' ~ adapter.quote('time')
) }}
, cleaned as (
    select
        username as user_username
        , context as useractivity_context_object
        , event as useractivity_event_object
        , event_source as useractivity_event_source
        , page as useractivity_page_url
        , session as useractivity_session_id
        , ip as useractivity_ip
        , host as useractivity_http_host
        , agent as useractivity_http_user_agent
        , accept_language as useractivity_http_accept_language
        , referer as useractivity_http_referer
        {% if event_type_from_name -%}
        , coalesce(name, event_type) as useractivity_event_type
        {%- else -%}
        , name as useractivity_event_name
        , event_type as useractivity_event_type
        {%- endif %}
        , {{ extract_course_id_from_tracking_log() }} as courserun_readable_id
        {% if api_enrollments -%}
        , coalesce(
            {{ try_cast(json_query_string('context', "'$.user_id'"), 'integer') }}
            , {{ try_cast(json_query_string('event', "'$.user_id'"), 'integer') }}
        ) as {{ user_id_column }}
        {%- else -%}
        , cast({{ json_query_string('context', "'$.user_id'") }} as integer) as {{ user_id_column }}
        {%- endif %}
        , {{ json_query_string('context', "'$.org_id'") }} as org_id
        , {{ json_query_string('context', "'$.path'") }} as useractivity_path
        {#- Log collector changes left `time` with either a T or a space before the
            clock. The T form is already ISO 8601, so the replacement leaves it as is. #}
        , {{ format_timestamp_as_iso8601(from_iso8601_timestamp_nanos(
            regexp_replace_with_backreferences(adapter.quote('time'), "'(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2}\.\d+)(.*?)'", "'$1T$2$3'")
        ), fractional_digits=9) }} as useractivity_timestamp
        , _dlt_load_id as useractivity_load_id
    from most_recent_source
)

select * from cleaned
{% endmacro %}
