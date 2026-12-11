-- The course runs a member of MIT staff may see learner data for in Superset, one row per
-- (user_email, platform, courserun_readable_id, grant_source). A user holding a run
-- through two sources has a row for each.
with openedx_course_roles as (
    select * from {{ ref('int__combined__openedx_user_course_roles') }}
)

, micromasters_program_roles as (
    select * from {{ ref('stg__micromasters__app__postgres__roles_role') }}
    where programrole_role in ('staff', 'instructor')
)

, micromasters_users as (
    select * from {{ ref('stg__micromasters__app__postgres__auth_user') }}
)

, programs as (
    select * from {{ ref('dim_program') }}
)

, program_courses as (
    select * from {{ ref('bridge_program_course') }}
)

, courses as (
    select * from {{ ref('dim_course') }}
    where is_current = true
)

, users as (
    select * from {{ ref('int__combined__users') }}
)

-- The table only changes when it is built, so the rows keep expires_on and the RLS
-- clause checks it as well.
, declared_grants as (
    select * from {{ ref('user_courserun_access_grants') }}
    where expires_on is null or expires_on >= current_date
)

, course_runs as (
    select
        platform
        , courserun_readable_id
        , course_readable_id
        , {{ platform_code("platform") }} as platform_code
        , case
            when courserun_readable_id like 'course-v1:%'
                then {{ dbt.split_part(dbt.split_part('courserun_readable_id', "':'", 2), "'+'", 1) }}
            when courserun_readable_id like '%/%/%'
                then {{ dbt.split_part('courserun_readable_id', "'/'", 1) }}
        end as courserun_organization
    from {{ ref('int__combined__course_runs') }}
)

-- The runs of a course, keyed by the course's platform and readable id. The same key can
-- name courses on two platforms (course-v1:PRO+AIGE on MITx Online and xPRO), so a course
-- covers runs on its own platform only. The exception: int__combined__course_runs files a
-- MITx course's edX.org runs under its MITx Online key, and a MITx Online course keeps
-- them, so DEDP's courses cover their edX.org runs (dim_course_run files those under
-- separate edX.org courses that belong to no program).
, course_key_runs as (
    select
        platform_code as course_platform_code
        , course_readable_id
        , platform
        , courserun_readable_id
    from course_runs

    union all

    select
        'mitxonline' as course_platform_code
        , course_readable_id
        , platform
        , courserun_readable_id
    from course_runs
    where platform_code = 'edxorg'
)

-- A program's runs, through its courses. A new run joins as soon as it is loaded.
, program_runs as (
    select distinct
        programs.platform_code as program_platform_code
        , programs.source_id as program_source_id
        , programs.program_readable_id
        , course_key_runs.platform
        , course_key_runs.courserun_readable_id
    from programs
    inner join program_courses
        on programs.program_pk = program_courses.program_fk
    inner join courses
        on program_courses.course_fk = courses.course_pk
    inner join course_key_runs
        on
            courses.course_readable_id = course_key_runs.course_readable_id
            and courses.primary_platform = course_key_runs.course_platform_code
)

-- The seed holds only the email's hash, so it resolves against every platform's users,
-- not only people who already hold an Open edX course role.
, declared_grant_users as (
    select distinct
        declared_grants.platform
        , declared_grants.scope_type
        , declared_grants.scope_id
        , declared_grants.expires_on
        , users.user_email
    from declared_grants
    inner join users
        on declared_grants.hashed_user_email = {{ generate_hash_id('users.user_email') }}
)

, openedx_course_role_access as (
    select distinct
        platform
        , courserun_readable_id
        , user_email
        , 'openedx_course_role' as grant_source
        , cast(null as date) as expires_on
    from openedx_course_roles
    where courseaccess_role in ('staff', 'instructor')
)

, micromasters_program_role_access as (
    select distinct
        program_runs.platform
        , program_runs.courserun_readable_id
        , micromasters_users.user_email
        , 'micromasters_program_role' as grant_source
        , cast(null as date) as expires_on
    from micromasters_program_roles
    inner join micromasters_users
        on micromasters_program_roles.user_id = micromasters_users.user_id
    inner join program_runs
        on cast(micromasters_program_roles.program_id as varchar) = program_runs.program_source_id
    where program_runs.program_platform_code = 'micromasters'
)

-- A grant names the platform of its program, course or organization. A program is
-- matched on dim_program's platform and covers its courses' runs; a course and an
-- organization cover runs on their platform (a course as course_key_runs has it).
, declared_grant_runs as (
    select
        program_runs.platform
        , program_runs.courserun_readable_id
        , declared_grant_users.user_email
        , declared_grant_users.expires_on
    from declared_grant_users
    inner join program_runs
        on
            declared_grant_users.scope_id = program_runs.program_readable_id
            and declared_grant_users.platform = program_runs.program_platform_code
    where declared_grant_users.scope_type = 'program'

    union all

    select
        course_key_runs.platform
        , course_key_runs.courserun_readable_id
        , declared_grant_users.user_email
        , declared_grant_users.expires_on
    from declared_grant_users
    inner join course_key_runs
        on
            declared_grant_users.scope_id = course_key_runs.course_readable_id
            and declared_grant_users.platform = course_key_runs.course_platform_code
    where declared_grant_users.scope_type = 'course'

    union all

    select
        course_runs.platform
        , course_runs.courserun_readable_id
        , declared_grant_users.user_email
        , declared_grant_users.expires_on
    from declared_grant_users
    inner join course_runs
        on
            lower(declared_grant_users.scope_id) = lower(course_runs.courserun_organization)
            and declared_grant_users.platform = course_runs.platform_code
    where declared_grant_users.scope_type = 'organization'
)

-- A run reached by several grants lasts as long as the longest of them, and a grant with
-- no expires_on has no end, so it outlasts every dated one (max alone would skip its null).
, declared_grant_access as (
    select
        platform
        , courserun_readable_id
        , user_email
        , 'declared_grant' as grant_source
        , case when count(expires_on) = count(*) then max(expires_on) end as expires_on
    from declared_grant_runs
    group by platform, courserun_readable_id, user_email
)

, combined_access as (
    select * from openedx_course_role_access
    union all
    select * from micromasters_program_role_access
    union all
    select * from declared_grant_access
)

select
    platform
    , courserun_readable_id
    , user_email
    , {{ generate_hash_id('user_email') }} as hashed_user_email
    , grant_source
    , expires_on
from combined_access
where trim(user_email) != ''
