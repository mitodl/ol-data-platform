-- One row per course run or program enrollment, for support staff looking up a learner
-- or a pasted list of learners. It answers "who is this person on each platform, what
-- are they enrolled in, was it deferred, and did they earn the certificate". It carries
-- no payment instrument, payer, income, address or demographic columns: those stay in
-- the orders and demographics datasets, which need their own roles.
with enrollment as (
    select * from {{ ref('tfact_enrollment') }}
)

, d_user as (
    select * from {{ ref('dim_user') }}
)

, course_run as (
    select * from {{ ref('dim_course_run') }}
    where is_current
)

, course as (
    select * from {{ ref('dim_course') }}
    where is_current
)

, program as (
    select * from {{ ref('dim_program') }}
)

, f_order as (
    select * from {{ ref('tfact_enrollment_order') }}
)

, contract as (
    select * from {{ ref('dim_contract') }}
)

, organization as (
    select * from {{ ref('dim_organization') }}
)

-- is_current picks one certificate per learner and run, an unrevoked one first, and
-- keeps a revoked one when it is all there is, so support can see the revocation. It
-- ranks across platforms, so an edX.org run's current certificate can be the
-- MicroMasters copy; the join below does not compare platforms for that reason.
, course_certificate as (
    select * from {{ ref('tfact_certificate') }}
    where certificate_scope = 'course' and is_current
)

-- is_current only drops program certificates deleted at the source, so a learner can
-- still hold several for one program. Keep one the same way is_current does for runs.
, program_certificate as (
    select *
    from (
        select
            *
            , row_number() over (
                partition by user_fk, program_fk, platform_fk
                order by
                    certificate_is_revoked asc nulls last
                    , certificate_issued_on desc nulls last
                    , certificate_key desc nulls last
            ) as row_num
        from {{ ref('tfact_certificate') }}
        where
            certificate_scope = 'program' and is_current
            and user_fk is not null and program_fk is not null
    ) as ranked
    where row_num = 1
)

select
    enrollment.enrollment_key
    , enrollment.enrollment_type
    , {{ platform_display_name('enrollment.platform') }} as platform
    , d_user.email as user_email
    , d_user.full_name as user_full_name
    , case enrollment.platform
        when 'mitxonline' then d_user.user_mitxonline_username
        when 'mitxpro' then d_user.user_mitxpro_username
        when 'residential' then d_user.user_residential_username
        when 'edxorg' then d_user.user_edxorg_username
        when 'bootcamps' then d_user.user_bootcamps_username
    end as user_username
    , d_user.user_global_id
    , d_user.mitlearn_user_id
    , d_user.mitxonline_application_user_id
    , d_user.user_mitxonline_username
    , d_user.mitxpro_application_user_id
    , d_user.user_mitxpro_username
    , d_user.edxorg_openedx_user_id
    , d_user.user_edxorg_username
    , d_user.user_residential_username
    , d_user.bootcamps_application_user_id
    , d_user.user_bootcamps_username
    , d_user.micromasters_user_id
    , course.course_readable_id
    , course.course_title
    , course_run.courserun_readable_id
    , course_run.courserun_title
    , course_run.courserun_start_on
    , course_run.courserun_end_on
    , program.program_readable_id
    , program.program_title
    , organization.organization_name
    , enrollment.enrollment_created_on
    , enrollment.enrollment_mode
    , enrollment.enrollment_status
    , enrollment.enrollment_is_active
    , enrollment.is_verified
    -- Set when the learner's order was bought for another run and moved here.
    , f_order.deferred_from_courserun_readable_id
    , f_order.order_reference_number
    , f_order.order_state
    , coalesce(course_certificate.certificate_issued_on, program_certificate.certificate_issued_on)
        as certificate_issued_on
    , coalesce(course_certificate.certificate_is_revoked, program_certificate.certificate_is_revoked)
        as certificate_is_revoked
    -- No link to a revoked certificate, which the application no longer serves.
    , case
        when not coalesce(course_certificate.certificate_is_revoked, program_certificate.certificate_is_revoked)
            then coalesce(
                {{ certificate_url('enrollment.platform', 'course_certificate.certificate_uuid') }}
                , {{ certificate_url('enrollment.platform', 'program_certificate.certificate_uuid', scope='program') }}
            )
    end as certificate_url
from enrollment
-- A lookup is by email or name, so an enrollment with no resolved user can't be found.
inner join d_user
    on enrollment.user_fk = d_user.user_pk
left join course_run
    on enrollment.courserun_fk = course_run.courserun_pk
left join course
    on course_run.course_fk = course.course_pk
left join program
    on enrollment.program_fk = program.program_pk
left join f_order
    on enrollment.enrollment_key = f_order.enrollment_key
left join contract
    on enrollment.contract_fk = contract.contract_pk
left join organization
    on contract.organization_fk = organization.organization_pk
left join course_certificate
    on
        enrollment.enrollment_type = 'course'
        and enrollment.user_fk = course_certificate.user_fk
        and enrollment.courserun_fk = course_certificate.courserun_fk
left join program_certificate
    on
        enrollment.enrollment_type = 'program'
        and enrollment.user_fk = program_certificate.user_fk
        and enrollment.program_fk = program_certificate.program_fk
        and enrollment.platform_fk = program_certificate.platform_fk
