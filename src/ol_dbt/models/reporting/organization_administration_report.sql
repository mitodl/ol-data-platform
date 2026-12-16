{{ config (
    materialized='table',
    partition_by=(['organization_key'] if target.type == 'starrocks' else none),
    properties=(
      none if target.type == 'starrocks'
      else {
        "format": "'PARQUET'",
        "partitioning": "ARRAY['organization_key']",
      }
    )
)
}}

with enrollment_detail as (
    select * from {{ ref('marts__combined_course_enrollment_detail') }}
)

, user_course_roles as (
    select * from {{ ref('int__combined__user_course_roles') }}
)

-- Engagement counts come from the daily activity fact, which defines them (see
-- metrics/): problems_attempted counts problem_check only, and a learner is active
-- on a day when the fact has a row for it, so a certificate day is not activity.
, daily_activity as (
    select * from {{ ref('afact_learner_courserun_daily_activity') }}
)

, dates as (
    select * from {{ ref('dim_date') }}
)

, users as (
    select user_pk, platform_email as email from {{ ref('dim_user') }}
)

, enrollment as (
    select * from {{ ref('tfact_enrollment') }}
    where platform = 'mitxonline' and enrollment_type = 'course'
)

, contract as (
    select * from {{ ref('dim_contract') }}
)

, organization as (
    select * from {{ ref('dim_organization') }}
)

, course_run as (
    select * from {{ ref('dim_course_run') }}
    where is_current = true
)

-- export_b2b_organization_data ships each organization the rows with its
-- organization_key, so a learner's organization comes from the contract they enrolled
-- under and never from the run alone: a run can be offered under several contracts,
-- and to learners outside any of them.
, enrollment_organization as (
    select distinct
        enrollment_detail.courserun_readable_id
        , enrollment_detail.user_email
        , organization.organization_key
        , organization.organization_name
    from enrollment_detail
    inner join enrollment
        on cast(enrollment_detail.courserunenrollment_id as varchar) = enrollment.enrollment_id
    inner join contract
        on enrollment.contract_fk = contract.contract_pk
    inner join organization
        on contract.organization_fk = organization.organization_pk
    where enrollment_detail.platform = '{{ var("mitxonline") }}'
)

-- Runs offered under a contract. Their learners without one get no organization, not
-- the course-role fallback.
, contract_courseruns as (
    select distinct course_run.courserun_readable_id
    from {{ ref('bridge_organization_courserun') }} as organization_courserun
    inner join course_run
        on organization_courserun.courserun_fk = course_run.courserun_pk
)

, org_field as (
    select
        distinct courserun_readable_id
        , organization
    from user_course_roles
)

, certificate_org_data as (
    select
        distinct courserun_readable_id
        , user_email
        , cast(substring(courseruncertificate_created_on, 1, 10) as date) as certificate_created_date
    from enrollment_detail
    where courseruncertificate_is_earned = true
)

, enroll_data as (
    select
        courserun_readable_id
        , max(courserun_title) as courserun_title
        , user_email
    from enrollment_detail
    group by
        courserun_readable_id
        , user_email
)

, enroll_activity as (
    select
        user_email
        , courserun_readable_id
        , min(cast(substring(courserunenrollment_created_on, 1, 10) as date)) as enroll_date
    from enrollment_detail
    where courserunenrollment_is_active
    group by
        user_email
        , courserun_readable_id
)

-- The fact is keyed on user_fk and this report on email, so the learner is the
-- dim_user.email of the fact's user_fk.
, activity_data as (
    select
        users.email as user_email
        , dates.date as activity_date
        , daily_activity.courserun_readable_id
        , daily_activity.chatbot_interactions
        , daily_activity.videos_played
        , daily_activity.problems_attempted
    from daily_activity
    inner join users
        on daily_activity.user_fk = users.user_pk
    inner join dates
        on daily_activity.activity_date_key = dates.date_key
)

, combined_data as (
    select
        user_email
        , activity_date
        , courserun_readable_id
        , chatbot_interactions
        , videos_played
        , problems_attempted
        , 1 as active_count
        , 0 as certificate_count
        , 0 as enrolled_count
    from activity_data

    union all

    select
        user_email
        , certificate_created_date as activity_date
        , courserun_readable_id
        , 0 as chatbot_interactions
        , 0 as videos_played
        , 0 as problems_attempted
        , 0 as active_count
        , 1 as certificate_count
        , 0 as enrolled_count
    from certificate_org_data

    union all

    select
        user_email
        , enroll_date as activity_date
        , courserun_readable_id
        , 0 as chatbot_interactions
        , 0 as videos_played
        , 0 as problems_attempted
        , 0 as active_count
        , 0 as certificate_count
        , 1 as enrolled_count
    from enroll_activity
)

, activity_day_data as (
    select
        user_email
        , activity_date
        , courserun_readable_id
        , sum(chatbot_interactions) as chatbot_interactions
        , sum(videos_played) as videos_played
        , sum(problems_attempted) as problems_attempted
        , max(active_count) as active_count
        , max(certificate_count) as certificate_count
        , max(enrolled_count) as enrolled_count
    from combined_data
    group by
        user_email
        , activity_date
        , courserun_readable_id
)

select
    enroll_data.courserun_readable_id
    , enroll_data.courserun_title
    , enroll_data.user_email
    , activity_day_data.enrolled_count
    , coalesce(enrollment_organization.organization_key, org_field.organization) as organization_key
    , enrollment_organization.organization_name
    , activity_day_data.activity_date
    , substring(cast(activity_day_data.activity_date as varchar), 1, 7) as activity_year_and_month
    , activity_day_data.chatbot_interactions as chatbot_used_count
    , activity_day_data.certificate_count
    , activity_day_data.videos_played as videos_watched
    , activity_day_data.problems_attempted as problems_count
    , coalesce(activity_day_data.active_count, 0) as active_count
    , activity_day_data.videos_played
    , activity_day_data.problems_attempted
from enroll_data
left join contract_courseruns
    on enroll_data.courserun_readable_id = contract_courseruns.courserun_readable_id
left join org_field
    on
        enroll_data.courserun_readable_id = org_field.courserun_readable_id
        and contract_courseruns.courserun_readable_id is null
left join activity_day_data
    on
        enroll_data.user_email = activity_day_data.user_email
        and enroll_data.courserun_readable_id = activity_day_data.courserun_readable_id
left join enrollment_organization
    on
        enroll_data.user_email = enrollment_organization.user_email
        and enroll_data.courserun_readable_id = enrollment_organization.courserun_readable_id
