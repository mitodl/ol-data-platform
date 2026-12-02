{{ config(materialized='table') }}

-- One row per learner per proctored exam grade, keyed on the exam offering (dim_exam_run).
-- A table, not incremental: about 21k rows, and a full rebuild picks up dim_user re-keys
-- without the stale-user_fk reselect tfact_grade carries.
with micromasters_grades as (
    select
        cast(proctoredexamgrade_id as varchar) as grade_id
        , 'micromasters' as platform
        , user_id
        , cast(examrun_id as varchar) as exam_run_source_id
        , cast(null as varchar) as courserun_readable_id
        , proctoredexamgrade_percentage_grade as grade_value
        , proctoredexamgrade_is_passing as is_passing
        , proctoredexamgrade_letter_grade as letter_grade
        , proctoredexamgrade_exam_on as exam_taken_on
        , proctoredexamgrade_created_on as grade_created_on
        , proctoredexamgrade_updated_on as grade_updated_on
    from {{ ref('stg__micromasters__app__postgres__grades_proctoredexamgrade') }}
)

-- Both MITx Online exam forms: grades on a dedicated exam course run, and scores on an
-- embedded 'proctored exam' unit for learners with no dedicated-run grade in that run. The
-- source has no single grade id across the two, so the run, learner and timestamp stand in.
-- The intermediate repeats a dedicated-run grade once per MicroMasters exam run naming its
-- course run, with only the semester and passing grade differing, so distinct keeps one.
, mitxonline_grades as (
    select distinct
        {{ dbt_utils.generate_surrogate_key([
            'courserun_readable_id', 'cast(user_id as varchar)', 'proctoredexamgrade_created_on'
        ]) }} as grade_id
        , 'mitxonline' as platform
        , user_id
        , cast(null as varchar) as exam_run_source_id
        , courserun_readable_id
        , proctoredexamgrade_grade as grade_value
        , cast(null as boolean) as is_passing
        , cast(null as varchar) as letter_grade
        , cast(null as varchar) as exam_taken_on
        , proctoredexamgrade_created_on as grade_created_on
        , cast(null as varchar) as grade_updated_on
    from {{ ref('int__mitxonline__proctored_exam_grades') }}
)

, combined_grades as (
    select * from micromasters_grades
    union all
    select * from mitxonline_grades
)

, exam_runs_by_source_id as (
    select exam_run_pk, source_id
    from {{ ref('dim_exam_run') }}
    where exam_run_source = 'micromasters'
)

-- A MITx Online grade belongs to the offering hosted on its course run. More than one
-- MicroMasters exam run can name the same course run; the newest wins, as in dim_course_run,
-- so the grade's offering carries the semester and passing grade that run reports.
, exam_runs_by_courserun as (
    select exam_run_pk, examrun_readable_id
    from (
        select
            exam_run_pk
            , examrun_readable_id
            , row_number() over (
                partition by examrun_readable_id
                order by examrun_updated_on desc nulls last, cast(source_id as bigint) desc
            ) as _row_num
        from {{ ref('dim_exam_run') }}
        where examrun_readable_id is not null
    ) as ranked_exam_runs
    where _row_num = 1
)

, user_lookup as (
    select user_pk, micromasters_user_id, mitxonline_application_user_id, user_mitxonline_username
    from {{ ref('dim_user') }}
    where user_pk is not null
)

-- dim_user keeps one micromasters_user_id per person, so a learner with two MicroMasters
-- accounts can only be found by one of them. For the other, fall back to the MITx Online
-- account MicroMasters links it to (social auth), which is the link the DEDP mart has always
-- matched MicroMasters and MITx Online grades on. Only a username that names one MicroMasters
-- user and one dim_user row is used, so the fallback cannot fan out.
, micromasters_mitxonline_usernames as (
    select user_id, max(user_mitxonline_username) as user_mitxonline_username
    from {{ ref('int__micromasters__users') }}
    where user_mitxonline_username is not null
    group by user_id
    having count(distinct user_mitxonline_username) = 1
)

, user_lookup_by_mitxonline_username as (
    select max(user_pk) as user_pk, user_mitxonline_username
    from user_lookup
    where user_mitxonline_username is not null
    group by user_mitxonline_username
    having count(*) = 1
)

, dim_platform_lookup as (
    select platform_pk, platform_readable_id
    from {{ ref('dim_platform') }}
)

select
    {{ dbt_utils.generate_surrogate_key(['combined_grades.grade_id', 'combined_grades.platform']) }}
        as exam_grade_pk
    , combined_grades.grade_id
    , coalesce(exam_runs_by_source_id.exam_run_pk, exam_runs_by_courserun.exam_run_pk) as exam_run_fk
    , coalesce(ul_micromasters.user_pk, ul_micromasters_fallback.user_pk, ul_mitxonline.user_pk) as user_fk
    , dim_platform_lookup.platform_pk as platform_fk
    , combined_grades.platform
    , combined_grades.grade_value
    , combined_grades.is_passing
    , combined_grades.letter_grade
    , combined_grades.exam_taken_on
    , combined_grades.grade_created_on
    , combined_grades.grade_updated_on
    , {{ iso8601_to_date_key('combined_grades.grade_created_on') }} as grade_date_key
from combined_grades
left join exam_runs_by_source_id
    on combined_grades.exam_run_source_id = exam_runs_by_source_id.source_id
left join exam_runs_by_courserun
    on combined_grades.courserun_readable_id = exam_runs_by_courserun.examrun_readable_id
left join user_lookup as ul_micromasters
    on
        combined_grades.platform = 'micromasters'
        and combined_grades.user_id = ul_micromasters.micromasters_user_id
left join micromasters_mitxonline_usernames
    on
        combined_grades.platform = 'micromasters'
        and ul_micromasters.user_pk is null
        and combined_grades.user_id = micromasters_mitxonline_usernames.user_id
left join user_lookup_by_mitxonline_username as ul_micromasters_fallback
    on micromasters_mitxonline_usernames.user_mitxonline_username = ul_micromasters_fallback.user_mitxonline_username
left join user_lookup as ul_mitxonline
    on
        combined_grades.platform = 'mitxonline'
        and combined_grades.user_id = ul_mitxonline.mitxonline_application_user_id
left join dim_platform_lookup on combined_grades.platform = dim_platform_lookup.platform_readable_id
