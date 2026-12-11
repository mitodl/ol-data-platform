with exam_grades as (
    select * from {{ ref('tfact_exam_grade') }}
)

, exam_runs as (
    select * from {{ ref('dim_exam_run') }}
)

-- dim_course can hold more than one is_current row per course during an SCD2 gap; take the
-- newest, as for dim_course_run in dim_exam_run.
, courses as (
    select course_pk, course_number, course_title
    from (
        select
            course_pk
            , course_number
            , course_title
            , row_number() over (
                partition by course_pk
                order by effective_date desc nulls last
            ) as _row_num
        from {{ ref('dim_course') }}
        where is_current
    ) as current_courses
    where _row_num = 1
)

, users as (
    select * from {{ ref('dim_user') }}
)

, grades as (
    select
        exam_grades.platform
        , exam_grades.user_fk
        , courses.course_number
        , courses.course_title
        , exam_runs.examrun_readable_id
        , exam_runs.semester
        , exam_runs.passing_grade
        , exam_grades.grade_value
        , exam_grades.grade_created_on
    from exam_grades
    inner join exam_runs on exam_grades.exam_run_fk = exam_runs.exam_run_pk
    left join courses on exam_runs.course_fk = courses.course_pk
)

, micromasters_grades as (
    select * from grades where platform = 'micromasters'
)

-- A MITx Online grade is dropped when the learner has a MicroMasters grade for an exam run on
-- the same course run: MicroMasters holds the grade of record for those exams.
, mitxonline_grades as (
    select mitxonline.*
    from grades as mitxonline
    where
        mitxonline.platform = 'mitxonline'
        and not exists (
            select 1
            from micromasters_grades
            where
                micromasters_grades.examrun_readable_id = mitxonline.examrun_readable_id
                and micromasters_grades.user_fk = mitxonline.user_fk
        )
)

, kept_grades as (
    select * from micromasters_grades
    union all
    select * from mitxonline_grades
)

select
    kept_grades.course_number
    , kept_grades.course_title
    , kept_grades.examrun_readable_id as examrun_courserun_readable_id
    , users.user_edxorg_username
    , users.user_mitxonline_username
    , users.full_name as user_full_name
    -- The platform email, which finds the learner on MicroMasters and MITx Online, not the
    -- Keycloak email.
    , users.platform_email as user_email
    , kept_grades.passing_grade as proctoredexamgrade_passing_grade
    , kept_grades.grade_value as proctoredexamgrade_percentage_grade
    , kept_grades.grade_created_on as proctoredexamgrade_created_on
    , kept_grades.semester
from kept_grades
left join users on kept_grades.user_fk = users.user_pk
