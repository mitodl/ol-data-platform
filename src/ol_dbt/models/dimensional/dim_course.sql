{{ config(
    materialized='incremental',
    unique_key=['course_pk', 'effective_date'],
    incremental_strategy='delete+insert',
    on_schema_change='append_new_columns'
) }}

-- Consolidate courses from all platforms
with mitxonline_courses as (
    select
        course_readable_id
        , course_id as source_id
        , course_title
        , course_number
        , course_description
        , course_is_live
        , 'mitxonline' as platform
    from {{ ref('int__mitxonline__courses') }}
)

, mitxpro_courses as (
    select
        course_readable_id
        , course_id as source_id
        , course_title
        -- Extract course_number from readable_id (format: course-v1:{org}+{course_number})
        , case
            when {{ array_length("split(course_readable_id, '+')") }} >= 2
                then split(course_readable_id, '+')[2]
        end as course_number
        , cast(null as varchar) as course_description  -- mitxpro doesn't have course_description
        , course_is_live
        , 'mitxpro' as platform
    from {{ ref('int__mitxpro__courses') }}
)

, mitx_course_titles as (
    -- int__mitx__courses can hold several rows for one course_number (e.g. the UAI.* numbers)
    select
        course_number
        , course_title
    from (
        select
            trim(course_number) as course_number
            , course_title
            , row_number() over (
                partition by trim(course_number)
                order by
                    is_on_mitxonline desc nulls last
                    , mitxonline_course_id asc nulls last
                    , course_readable_id asc nulls last
            ) as _row_num
        from {{ ref('int__mitx__courses') }}
        where course_number is not null and course_title is not null
    )
    where _row_num = 1
)

, edxorg_courses as (
    -- edxorg has no native course table — courses are represented only at the courserun level.
    -- One row per course_readable_id is synthesized by collapsing all course runs for a given
    -- course_readable_id down to the single most-recent run (by courserun_start_date desc nulls
    -- last), which supplies the course-level attributes (title, course_number, is_live).
    -- course_title is the int__mitx__courses title for the course_number (MITx Online's when the
    -- course is on MITx Online), falling back to the latest run's title.
    -- source_id is always null for edxorg courses because edxorg exposes no integer course ID.
    --
    -- Implementation note — QUALIFY collapse via ROW_NUMBER subquery:
    -- The natural way to write this in DuckDB/Snowflake/BigQuery would be:
    --   QUALIFY row_number() OVER (PARTITION BY course_readable_id
    --                              ORDER BY courserun_start_date DESC NULLS LAST) = 1
    -- Trino does not support the QUALIFY clause, so the equivalent pattern is used instead:
    -- ROW_NUMBER() is computed in an inner subquery and the outer query filters WHERE _row_num = 1.
    -- The semantics are identical — exactly one row is kept per course_readable_id.
    select
        latest_runs.course_readable_id
        , latest_runs.source_id
        , coalesce(mitx_course_titles.course_title, latest_runs.course_title) as course_title
        , latest_runs.course_number
        , latest_runs.course_description
        , latest_runs.course_is_live
        , latest_runs.platform
    from (
        select
            course_readable_id
            , cast(null as integer) as source_id
            , courserun_title as course_title
            , course_number
            , cast(null as varchar) as course_description
            , courserun_is_published as course_is_live
            , 'edxorg' as platform
            , row_number() over (
                partition by course_readable_id
                order by courserun_start_date desc nulls last
            ) as _row_num
        from {{ ref('int__edxorg__mitx_courseruns') }}
    ) as latest_runs
    left join mitx_course_titles
        on trim(latest_runs.course_number) = mitx_course_titles.course_number
    where latest_runs._row_num = 1
)

, ocw_courses as (
    select
        course_readable_id
        , cast(null as integer) as source_id
        , course_title
        , course_primary_course_number as course_number
        , course_description
        , course_is_live
        , 'ocw' as platform
    from {{ ref('int__ocw__courses') }}
)

, bootcamps_course_numbers as (
    select distinct
        course_id
        , case
            when {{ array_length("split(courserun_readable_id, '+')") }} >= 2
                then split(courserun_readable_id, '+')[2]
        end as course_number
        -- Use course_readable_id from int__bootcamps__course_runs which already has course_id
        -- appended for uniqueness — no need to extract from courserun_readable_id here
        , course_readable_id
    from {{ ref('int__bootcamps__course_runs') }}
    where course_readable_id is not null
)

, bootcamps_courses as (
    select
        course_numbers.course_readable_id as course_readable_id
        , courses.course_id as source_id
        , courses.course_title
        , course_numbers.course_number
        , cast(null as varchar) as course_description
        , cast(null as boolean) as course_is_live
        , 'bootcamps' as platform
    from {{ ref('int__bootcamps__courses') }} as courses
    left join bootcamps_course_numbers as course_numbers on courses.course_id = course_numbers.course_id
)

-- Emeritus and Global Alumni have no course table. Courses that xPro already holds for a
-- partner's code are in mitxpro_courses, and their runs link to those in dim_course_run. The
-- rest are added here, one per prefixed course code parsed from the Wrike run codes, with the
-- title of the most recent run. source_id is null because these platforms expose no course ID.
, mitxpro_course_codes as (
    {{ wrike_course_codes_of_mitxpro_courses() }}
)

, emeritus_global_alumni_runs as (
    select
        'emeritus' as platform
        , {{ wrike_course_code('courserun_external_readable_id') }} as course_readable_id
        , {{ wrike_course_code('courserun_external_readable_id', include_partner=false) }} as course_number
        , courserun_title
        , courserun_start_on
        , courserun_end_on
        , enrollment_created_on as recency_on
    from {{ ref('stg__emeritus__api__bigquery__user_enrollments') }}

    union all

    select
        'global_alumni' as platform
        , {{ wrike_course_code('courserun_external_readable_id') }} as course_readable_id
        , {{ wrike_course_code('courserun_external_readable_id', include_partner=false) }} as course_number
        , courserun_title
        , courserun_start_on
        , courserun_end_on
        , user_gdpr_consent_date as recency_on
    from {{ ref('stg__global_alumni__api__bigquery__user_enrollments') }}
)

, emeritus_global_alumni_courses as (
    select
        course_readable_id
        , cast(null as integer) as source_id
        -- Run titles end in the run month, e.g. "Leading Teams (Mar-2025)"
        , trim({{ regexp_replace_all('courserun_title', "'\\s*\\([A-Za-z]{3}-[0-9]{4}\\)\\s*$'", "''") }})
        as course_title
        , course_number
        , cast(null as varchar) as course_description
        , cast(null as boolean) as course_is_live
        , platform
    from (
        select
            runs.*
            , row_number() over (
                partition by runs.platform, runs.course_readable_id
                order by
                    runs.courserun_start_on desc
                    , runs.courserun_end_on desc
                    , runs.recency_on desc
                    , runs.courserun_title asc nulls last
            ) as _row_num
        from emeritus_global_alumni_runs as runs
        left join mitxpro_course_codes
            on runs.course_readable_id = mitxpro_course_codes.wrike_course_code
        where
            runs.course_readable_id is not null
            and mitxpro_course_codes.wrike_course_code is null
    ) as runs
    where _row_num = 1
)

, combined_courses as (
    select * from mitxonline_courses
    union all
    select * from mitxpro_courses
    union all
    select * from edxorg_courses
    union all
    select * from ocw_courses
    union all
    select * from bootcamps_courses
    union all
    select * from emeritus_global_alumni_courses
)

-- All (platform, course_readable_id) combinations are kept as distinct rows.
-- No cross-platform deduplication: the same course_readable_id on mitxonline and
-- mitxpro/edxorg produces separate rows, each with its own course_pk.
, current_courses as (
    select * from combined_courses
)

-- SCD Type 2 logic: Detect changes
, incoming as (
    select distinct
        {{ dbt_utils.generate_surrogate_key([
            'platform',
            'course_readable_id'
        ]) }} as course_pk
        , course_readable_id
        , source_id
        , course_number
        , course_title
        , course_description
        , course_is_live
        , platform as primary_platform
        , current_timestamp as effective_date
        , {{ null_timestamp() }} as end_date
        , true as is_current
    from current_courses
)

{% if is_incremental() %}
, unchanged_keys as (
    {{ scd2_unchanged_keys(
        'incoming',
        this,
        ['course_readable_id', 'primary_platform'],
        ['course_title', 'course_number', 'course_description', 'course_is_live']
    ) }}
)

-- Only include new courses or courses with changed attributes
, new_and_changed_courses as (
    select incoming.*
    from incoming
    where not exists (
        select 1
        from unchanged_keys
        where
            unchanged_keys.course_readable_id = incoming.course_readable_id
            and unchanged_keys.primary_platform = incoming.primary_platform
    )
)

-- Expire every current row of a changed key, including extra current rows left by
-- conflicting upstream copies
, records_to_expire as (
    select distinct
        existing.course_pk
        , existing.course_readable_id
        , existing.source_id
        , existing.course_number
        , existing.course_title
        , existing.course_description
        , existing.course_is_live
        , existing.primary_platform
        , existing.effective_date
        , current_timestamp as end_date
        , false as is_current
    from {{ this }} as existing
    where
        existing.is_current = true
        and (
            exists (
                select 1
                from new_and_changed_courses as new_records
                where
                    existing.course_readable_id = new_records.course_readable_id
                    and existing.primary_platform = new_records.primary_platform
            )
            -- A synthesized course is dropped from the source once xPro holds a course for its
            -- code, so it has no replacement row to trigger the expiry above
            or (
                existing.primary_platform in ('emeritus', 'global_alumni')
                and not exists (
                    select 1
                    from current_courses
                    where
                        existing.course_readable_id = current_courses.course_readable_id
                        and existing.primary_platform = current_courses.platform
                )
            )
        )
)

, combined as (
    select * from new_and_changed_courses
    union all
    select * from records_to_expire
)

select * from combined
{% else %}
select * from incoming
{% endif %}
