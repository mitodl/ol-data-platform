{{ config(materialized='table') }}

-- One row per proctored exam offering: a sitting of a DEDP proctored exam for one course in
-- one term. Two sources:
-- - micromasters: every MicroMasters exam run (exams_examrun). Pearson-era runs have no
--   edx_exam_course_key, so no course run; later runs name the MITx Online course run that
--   hosts the exam.
-- - mitxonline: a MITx Online course run hosting an exam that no exam run names. That is a
--   run holding an embedded 'proctored exam' unit, which dim_course_run gives a semester from
--   the run tag, or a dedicated exam run (title ending 'proctored exam', the predicate
--   int__mitxonline__proctored_exam_grades reads its grades with), which may have no semester.
-- A table, not SCD2: an offering's term and passing grade are set when it is scheduled, and
-- the grades that hang off it are keyed by the offering, not by a version of it.
with examruns as (
    select * from {{ ref('stg__micromasters__app__postgres__exams_examrun') }}
)

, micromasters_courses as (
    select course_id, course_number
    from {{ ref('stg__micromasters__app__postgres__courses_course') }}
)

-- MicroMasters courses have no dim_course rows, and each DEDP course number has several
-- (edX.org MITx/..., MITx+..., OCW, MITx Online). The MITx Online course is the one the
-- exams run on and is the only platform with exactly one row per DEDP number, so it wins;
-- edX.org and then the newest row are fallbacks for a number MITx Online lacks.
, dedp_courses as (
    select course_pk, course_number
    from (
        select
            course_pk
            , course_number
            , row_number() over (
                partition by course_number
                order by
                    case primary_platform when 'mitxonline' then 1 when 'edxorg' then 2 else 3 end nulls last
                    , effective_date desc nulls last
                    , course_readable_id asc nulls last
            ) as _row_num
        from {{ ref('dim_course') }}
        where is_current
    ) as current_courses
    where _row_num = 1
)

-- dim_course_run can hold more than one is_current row per run during an SCD2 gap; take the
-- newest. Exam run readable ids are MITx Online course run ids, so only that platform is read.
, mitxonline_courseruns as (
    select courserun_pk, courserun_readable_id, courserun_title, source_id, course_fk, semester
    from (
        select
            courserun_pk
            , courserun_readable_id
            , courserun_title
            , source_id
            , course_fk
            , semester
            , row_number() over (
                partition by courserun_readable_id
                order by effective_date desc nulls last
            ) as _row_num
        from {{ ref('dim_course_run') }}
        where platform = 'mitxonline' and is_current
    ) as current_courseruns
    where _row_num = 1
)

, micromasters_exam_runs as (
    select
        'micromasters' as exam_run_source
        , cast(examruns.examrun_id as varchar) as source_id
        , examruns.examrun_readable_id
        , examruns.exam_series_code
        , examruns.examrun_semester as semester
        , examruns.examrun_passing_grade as passing_grade
        , examruns.examrun_description
        , examruns.examrun_is_authorized
        , dedp_courses.course_pk as course_fk
        , mitxonline_courseruns.courserun_pk as courserun_fk
        , examruns.examrun_created_on
        , examruns.examrun_updated_on
    from examruns
    left join micromasters_courses on examruns.course_id = micromasters_courses.course_id
    left join dedp_courses on micromasters_courses.course_number = dedp_courses.course_number
    left join mitxonline_courseruns on examruns.examrun_readable_id = mitxonline_courseruns.courserun_readable_id
)

, mitxonline_exam_runs as (
    select
        'mitxonline' as exam_run_source
        , cast(mitxonline_courseruns.source_id as varchar) as source_id
        , mitxonline_courseruns.courserun_readable_id as examrun_readable_id
        , cast(null as varchar) as exam_series_code
        , mitxonline_courseruns.semester
        , cast(null as double) as passing_grade
        , cast(null as varchar) as examrun_description
        , cast(null as boolean) as examrun_is_authorized
        , mitxonline_courseruns.course_fk
        , mitxonline_courseruns.courserun_pk as courserun_fk
        , cast(null as varchar) as examrun_created_on
        , cast(null as varchar) as examrun_updated_on
    from mitxonline_courseruns
    left join examruns on mitxonline_courseruns.courserun_readable_id = examruns.examrun_readable_id
    where
        examruns.examrun_id is null
        and (
            mitxonline_courseruns.semester is not null
            or lower(mitxonline_courseruns.courserun_title) like '%proctored exam'
        )
)

, combined as (
    select * from micromasters_exam_runs
    union all
    select * from mitxonline_exam_runs
)

select
    {{ dbt_utils.generate_surrogate_key(['exam_run_source', 'source_id']) }} as exam_run_pk
    , exam_run_source
    , source_id
    , examrun_readable_id
    , exam_series_code
    , semester
    , passing_grade
    , examrun_description
    , examrun_is_authorized
    , course_fk
    , courserun_fk
    , examrun_created_on
    , examrun_updated_on
from combined
