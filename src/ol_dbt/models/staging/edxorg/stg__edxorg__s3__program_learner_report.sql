{#-
  Incremental because the raw table appends every daily report, each a full
  snapshot of its program: 13.9B rows for 15M keys (2026-12). A full rebuild on
  StarRocks spills to S3 and runs past insert_timeout. An incremental build
  reads only the loads since the last one, about 15M rows a day.

  An incremental build merges its batch with the stored rows for the same keys:
  the newest report wins, as in a full build, and the certificate award date and
  program completion combine the stored values with the batch's. The dlt
  backfill loads reports in no particular order, so a batch can carry a report
  older than the stored one.

  The insert_then_delete strategy writes the batch before deleting the keys'
  older rows, so a build that fails between the two leaves a key with two
  stored rows, not none. The merge reads both: the newer row already holds what
  the older one did, so the newest report still wins and the award date and
  completion come out the same.
-#}
{{ config(
    materialized="incremental",
    unique_key=['user_id', 'program_uuid', 'courserun_readable_id'],
    incremental_strategy='insert_then_delete',
    build_version_column='learnerreport_build_version',
    on_schema_change='append_new_columns',
    views_enabled=false
) }}

{%- set stored_load_id = stored_dlt_load_id('learnerreport_load_id') %}
{%- set row_columns = [
    'org_id', 'program_type', 'program_uuid', 'program_title', 'user_username', 'user_full_name'
    , 'courserun_readable_id', 'course_title', 'courserunenrollment_enrollment_mode', 'user_id'
    , 'user_has_completed_course', 'courserunenrollment_is_active', 'user_has_purchased_as_bundle'
    , 'user_roles', 'courserungrade_letter_grade', 'courserungrade_grade', 'courserun_start_on'
    , 'courserunenrollment_created_on', 'completed_course_on', 'courseactivity_last_activity_date'
    , 'courserunenrollment_unenrolled_on', 'courserunenrollment_upgraded_on'
    , 'learnerreport_report_date', 'learnerreport_source_file_modified_at'
] %}

with source as (
    select
        *
        -- Each report is a full snapshot of its program, so a key's newest row is the one
        -- in its newest report. The file's mtime does not order the backlog, which was
        -- copied into the landing zone in bulk, so the report date in its name leads.
        , {{ regexp_extract_or_null('_source_file', "'learner_report__(\\d{4}-\\d{2}-\\d{2})\\.csv$'", 1) }} as report_date
        , case
            when date_program_certificate_awarded = 'null' then null -- noqa: ST10
            else
            -- Try parsing once and handle both formats
                coalesce(
                    {{ try_or_null(cast_timestamp_to_iso8601(date_parse('date_program_certificate_awarded', "'%Y-%m-%dT%H:%i:%sZ'", strict=false))) }}
                    , {{ cast_timestamp_to_iso8601(date_parse(
                        'date_program_certificate_awarded', "'%Y-%m-%d %H:%i:%s Z'"
                        , null_when="{} = 'null' or " ~ date_parse('{}', "'%Y-%m-%dT%H:%i:%sZ'", strict=false) ~ " is not null"
                    )) }}
                )

        end as program_certificate_awarded_at
    from {{ source('ol_warehouse_raw_data','raw__edxorg__s3__program_learner_report') }}
    where {{ dlt_load_id_window(
        stored_load_id,
        raw_relation=source('ol_warehouse_raw_data', 'raw__edxorg__s3__program_learner_report')
    ) }}
)

{{ deduplicate_raw_table(
    raw_table='raw__edxorg__s3__program_learner_report'
    , partition_columns='user_id, course_run_key, program_uuid'
    , first_by='report_date'
) }}

-- The newest load this build read, stored on every row it writes as the next build's
-- watermark. A row's own load id would not move it for a load whose rows all lose.
, batch_load as (
    select max(_dlt_load_id) as batch_load_id from source
)

, batch_program_certificate as (
    select
        cast(user_id as integer) as user_id
        , program_uuid
        , course_run_key as courserun_readable_id
        -- The six reports dated 2024-12-10 through 2024-12-16 each fill the award date
        -- on about 460k rows, most for learners who have not completed the program and
        -- some later than the report itself, so their award dates are ignored.
        , min(
            case
                when report_date not between '2024-12-10' and '2024-12-16'
                    then program_certificate_awarded_at
            end
        ) as earliest_program_cert_award_on
        , max(completed_program) as ever_completed_program
    from source
    group by 1, 2, 3
)

, cleaned as (

    select
        authoring_institution as org_id
        , program_type
        , program_uuid
        , username as user_username
        , name as user_full_name
        , course_run_key as courserun_readable_id
        , course_title
        , track as courserunenrollment_enrollment_mode
        , cast(user_id as integer) as user_id
        , cast(completed as boolean) as user_has_completed_course
        , cast(currently_enrolled as boolean) as courserunenrollment_is_active
        , cast(purchased_as_bundle as boolean) as user_has_purchased_as_bundle
        , if(user_roles = 'null', null, user_roles) as user_roles -- noqa: ST10
        , if(letter_grade = 'null', null, letter_grade) as courserungrade_letter_grade -- noqa: ST10
        , if(grade = 'null', null, grade) as courserungrade_grade
        , case
            when program_uuid like '%941d3eaf56966c7' then 'Finance'
            when program_uuid like '%3173ff51e11a748' then 'MIT Finance'
            when program_uuid like '%8c11bfd9c0d7b07' then 'Statistics and Data Science (General Track)'
            when program_uuid like '%cd7c6461dd9b1d4' then 'Statistics and Data Science (Social Sciences Track)'
            else program_title
        end as program_title
        , {{ cast_timestamp_to_iso8601(date_parse('course_run_start_date', "'%Y-%m-%d %H:%i:%s Z'")) }} as courserun_start_on
        , {{ cast_timestamp_to_iso8601(date_parse('date_first_enrolled', "'%Y-%m-%d %H:%i:%s Z'")) }} as courserunenrollment_created_on
        , case
            when date_completed = 'null' then null -- noqa: ST10
            else {{ cast_timestamp_to_iso8601(date_parse('date_completed', "'%Y-%m-%d %H:%i:%s Z'", null_when="{} = 'null'")) }}
        end as completed_course_on
        , case
            when last_activity_date = 'null' then null -- noqa: ST10
            else {{ cast_date_to_iso8601('last_activity_date', null_when="{} = 'null'") }}
        end as courseactivity_last_activity_date
        , case
            when date_last_unenrolled = 'null' then null -- noqa: ST10
            else {{ cast_timestamp_to_iso8601(date_parse('date_last_unenrolled', "'%Y-%m-%d %H:%i:%s Z'", null_when="{} = 'null'")) }}
        end as courserunenrollment_unenrolled_on
        , case
            when date_first_upgraded_to_verified = 'null' then null -- noqa: ST10
            else {{ cast_timestamp_to_iso8601(date_parse('date_first_upgraded_to_verified', "'%Y-%m-%d %H:%i:%s Z'", null_when="{} = 'null'")) }}
        end as courserunenrollment_upgraded_on
        , report_date as learnerreport_report_date
        , _file_modified_at as learnerreport_source_file_modified_at
    from most_recent_source

)

{%- if stored_load_id is not none %}
-- A key can have two stored rows after a build that failed between its INSERT and
-- DELETE, so the stored award date and completion are combined across them.
, stored_program_certificate as (
    select
        stored.user_id
        , stored.program_uuid
        , stored.courserun_readable_id
        , min(stored.program_certificate_awarded_on) as program_certificate_awarded_on
        , max(
            case
                when stored.user_has_completed_program then 1
                when not stored.user_has_completed_program then 0
            end
        ) as completed_program_flag
    from {{ this }} as stored
    inner join batch_program_certificate as batch
        on
            stored.user_id = batch.user_id
            and stored.program_uuid = batch.program_uuid
            and stored.courserun_readable_id = batch.courserun_readable_id
    group by stored.user_id, stored.program_uuid, stored.courserun_readable_id
)
{%- endif %}

, candidates as (
    select {{ row_columns | join(', ') }}
    from cleaned
    {%- if stored_load_id is not none %}
    union all
    select {% for column in row_columns %}stored.{{ column }}{{ ', ' if not loop.last }}{% endfor %}
    from {{ this }} as stored
    inner join batch_program_certificate as batch
        on
            stored.user_id = batch.user_id
            and stored.program_uuid = batch.program_uuid
            and stored.courserun_readable_id = batch.courserun_readable_id
    {%- endif %}
)

{{ deduplicate_raw_table(
    order_by=['learnerreport_report_date', 'learnerreport_source_file_modified_at']
    , partition_columns='user_id, program_uuid, courserun_readable_id'
    , source_cte='candidates'
) }}

, program_certificate as (
    select
        batch.user_id
        , batch.program_uuid
        , batch.courserun_readable_id
    {%- if stored_load_id is not none %}
        , case
            when stored.program_certificate_awarded_on is null then batch.earliest_program_cert_award_on
            when batch.earliest_program_cert_award_on is null then stored.program_certificate_awarded_on
            else least(stored.program_certificate_awarded_on, batch.earliest_program_cert_award_on)
        end as program_certificate_awarded_on
        , case
            when stored.completed_program_flag is null then cast(batch.ever_completed_program as boolean)
            when batch.ever_completed_program is null then stored.completed_program_flag = 1
            else stored.completed_program_flag = 1 or cast(batch.ever_completed_program as boolean)
        end as user_has_completed_program
    from batch_program_certificate as batch
    left join stored_program_certificate as stored
        on
            batch.user_id = stored.user_id
            and batch.program_uuid = stored.program_uuid
            and batch.courserun_readable_id = stored.courserun_readable_id
    {%- else %}
        , batch.earliest_program_cert_award_on as program_certificate_awarded_on
        , cast(batch.ever_completed_program as boolean) as user_has_completed_program
    from batch_program_certificate as batch
    {%- endif %}
)

select
    most_recent_candidates.org_id
    , most_recent_candidates.program_type
    , most_recent_candidates.program_uuid
    , most_recent_candidates.program_title
    , most_recent_candidates.user_username
    , most_recent_candidates.user_full_name
    , most_recent_candidates.courserun_readable_id
    , most_recent_candidates.course_title
    , most_recent_candidates.courserunenrollment_enrollment_mode
    , most_recent_candidates.user_id
    , most_recent_candidates.user_has_completed_course
    , program_certificate.user_has_completed_program
    , most_recent_candidates.courserunenrollment_is_active
    , most_recent_candidates.user_has_purchased_as_bundle
    , most_recent_candidates.user_roles
    , most_recent_candidates.courserungrade_letter_grade
    , most_recent_candidates.courserungrade_grade
    , most_recent_candidates.courserun_start_on
    , most_recent_candidates.courserunenrollment_created_on
    , most_recent_candidates.completed_course_on
    , most_recent_candidates.courseactivity_last_activity_date
    , most_recent_candidates.courserunenrollment_unenrolled_on
    , most_recent_candidates.courserunenrollment_upgraded_on
    , program_certificate.program_certificate_awarded_on
    , {{ regexp_extract_or_null('most_recent_candidates.program_title', "'\((.*?)\)'", 1) }} as program_track
    , most_recent_candidates.learnerreport_report_date
    , most_recent_candidates.learnerreport_source_file_modified_at
    , batch_load.batch_load_id as learnerreport_load_id
    , {{ dbt_build_version() }} as learnerreport_build_version
from most_recent_candidates
cross join batch_load
left join program_certificate
    on
        most_recent_candidates.user_id = program_certificate.user_id
        and most_recent_candidates.program_uuid = program_certificate.program_uuid
        and most_recent_candidates.courserun_readable_id = program_certificate.courserun_readable_id
