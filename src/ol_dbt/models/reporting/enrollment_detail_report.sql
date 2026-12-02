with enrollment as (
    select
        *
        , case platform
            when 'bootcamps' then '{{ var("bootcamps") }}'
            when 'edxorg' then '{{ var("edxorg") }}'
            when 'emeritus' then '{{ var("emeritus") }}'
            when 'global_alumni' then '{{ var("global_alumni") }}'
            when 'mitxonline' then '{{ var("mitxonline") }}'
            when 'mitxpro' then '{{ var("mitxpro") }}'
            when 'residential' then '{{ var("residential") }}'
            else platform
        end as platform_display
    from {{ ref('tfact_enrollment') }}
)

, course_run as (
    select * from {{ ref('dim_course_run') }}
    where is_current = true
)

, course as (
    select * from {{ ref('dim_course') }}
    where is_current = true
)

, f_certificate as (
    select * from {{ ref('tfact_certificate') }}
    where certificate_scope = 'course'
        and certificate_is_revoked = false
        and is_current = true
)

, grade as (
    select * from {{ ref('tfact_grade') }}
)

-- The organization comes from the contract the learner enrolled under. A run can be
-- offered under several contracts, so joining the run to the bridge would fan out.
, contract as (
    select * from {{ ref('dim_contract') }}
)

, organization as (
    select * from {{ ref('dim_organization') }}
)

, d_user as (
    select * from {{ ref('dim_user') }}
)

, f_order as (
    select * from {{ ref('tfact_enrollment_order') }}
)

, discount as (
    select * from {{ ref('dim_discount') }}
)

, payment as (
    select
        payment_id
        , order_id
        , user_fk
        , platform_fk
        , payment_method_fk
        , transaction_amount
        , transaction_created_on
    from (
        select
            *
            , row_number() over (
                partition by order_id, platform_fk
                order by transaction_created_on desc, payment_id desc
            ) as row_num
        from {{ ref('tfact_payment') }}
        -- xPRO records a payment as a CyberSource 'sale' receipt, and keeps the
        -- cancelled, declined and errored attempts beside the accepted one
        where
            transaction_type = 'payment'
            or (transaction_type = 'sale' and is_successful)
    ) as subquery
    where row_num = 1
)

, payment_method as (
    select * from {{ ref('dim_payment_method') }}
)

, d_user_payer as (
    select * from {{ ref('dim_user') }}
)

, program as (
    select * from {{ ref('dim_program') }}
)

, discount_type as (
    select * from {{ ref('dim_discount_type') }}
)

, combined_discounts as (
    select * from {{ ref('marts__combined_discounts') }}
)

, discount_names as (
    select
        discount_code
        , platform
        , discount_name
    from combined_discounts
    group by
        discount_code
        , platform
        , discount_name
)

, combined__orders as (
    select * from {{ ref('marts__combined__orders') }}
)

, order_emails as (
    select
        order_id
        , platform
        , courserun_readable_id
        , user_email
        , redeemed_email
        , order_type
    from combined__orders
    group by
        order_id
        , platform
        , courserun_readable_id
        , user_email
        , redeemed_email
        , order_type
)

, combined_enrollment_detail as (
    select * from {{ ref('marts__combined_course_enrollment_detail') }}
)

, enrollment_upgrades as (
    select
        order_id
        , platform
        , courserun_readable_id
        , user_email
        , max(courserunenrollment_upgraded_on) as courserunenrollment_upgraded_on
    from combined_enrollment_detail
    group by
        order_id
        , platform
        , courserun_readable_id
        , user_email
)

, course_passed_counts as (
    select
        user_email
        , count(distinct course_title) as num_of_course_passed
    from combined_enrollment_detail
    where courserungrade_is_passing = true
    group by user_email
)

select
    enrollment.enrollment_key
    , enrollment.platform_display as platform
    , enrollment.enrollment_id as courserunenrollment_id
    , course.course_readable_id
    , course.course_title
    , {{ is_courserun_current('course_run.courserun_start_on', 'course_run.courserun_end_on') }}
        as courserun_is_current
    , course_run.courserun_readable_id
    , course_run.courserun_start_on
    , course_run.courserun_end_on
    , course_run.courserun_title
    , enrollment.enrollment_created_on as courserunenrollment_created_on
    , enrollment.enrollment_mode as courserunenrollment_enrollment_mode
    , enrollment.enrollment_status as courserunenrollment_enrollment_status
    , enrollment.enrollment_is_active as courserunenrollment_is_active
    , enrollment_upgrades.courserunenrollment_upgraded_on
    , f_certificate.certificate_created_on as courseruncertificate_created_on
    , f_certificate.certificate_issued_on as courseruncertificate_issued_on
    , case when f_certificate.certificate_issued_on is not null then true else false end as courseruncertificate_is_earned
    , case enrollment.platform
        when 'mitxonline' then
            case when f_certificate.certificate_uuid is not null
            then concat('{{ var("mitlearn_url") }}', '/certificate/course/', f_certificate.certificate_uuid)
            else null end
        when 'mitxpro' then
            case when f_certificate.certificate_uuid is not null
            then concat('https://xpro.mit.edu/certificate/', f_certificate.certificate_uuid)
            else null end
        when 'bootcamps' then
            case when f_certificate.certificate_uuid is not null
            then concat('https://bootcamps.mit.edu/certificate/', f_certificate.certificate_uuid)
            else null end
        else null
    end as courseruncertificate_url
    , grade.grade_value as courserungrade_grade
    , grade.is_passing as courserungrade_is_passing
    , organization.organization_key
    , organization.organization_name
    , d_user.address_country as user_country_code
    , d_user.highest_education as user_highest_education
    , d_user.full_name as user_full_name
    , case enrollment.platform
        when 'mitxonline' then d_user.user_mitxonline_username
        when 'mitxpro' then d_user.user_mitxpro_username
        when 'residential' then d_user.user_residential_username
        when 'edxorg' then d_user.user_edxorg_username
        else null
      end as user_username
    , d_user.email as user_email
    , course_passed_counts.num_of_course_passed
    , discount.discount_code as coupon_code
    , discount_names.discount_name as coupon_name
    , discount.discount_amount as discount
    , f_order.order_id
    , f_order.order_reference_number
    , f_order.order_state
    , f_order.order_updated_on
    , f_order.program_order_id
    , program_discount.discount_code as program_coupon_code
    , payment.transaction_amount as receipt_payment_amount
    , payment_method.payment_method_name as receipt_payment_method
    , payment.transaction_created_on as receipt_payment_timestamp
    , d_user_payer.email as receipt_payer_email
    , f_order.line_price as unit_price
    , program.program_name
    , discount_type.discount_type_name
    , order_emails.redeemed_email
    , case when order_emails.order_type = 'B2B' then true 
        when contract.b2b_contract_is_active = true then true 
        else null
        end 
    as b2b_indicator
    , if(
        enrollment.platform = 'mitxonline'
        , concat('https://mitxonline.mit.edu/orders/receipt/', cast(f_order.order_id as varchar))
        , null
    ) as receipt_url
from enrollment
inner join course_run
    on enrollment.courserun_fk = course_run.courserun_pk
left join course
    on course_run.course_fk = course.course_pk
left join f_certificate
    on
        enrollment.user_fk = f_certificate.user_fk
        and enrollment.courserun_fk = f_certificate.courserun_fk
        and enrollment.platform_fk = f_certificate.platform_fk
left join grade
    on
        enrollment.user_fk = grade.user_fk
        and enrollment.courserun_fk = grade.courserun_fk
        and enrollment.platform_fk = grade.platform_fk
left join contract
    on enrollment.contract_fk = contract.contract_pk
left join organization
    on contract.organization_fk = organization.organization_pk
inner join d_user
    on enrollment.user_fk = d_user.user_pk
left join f_order
    on enrollment.enrollment_key = f_order.enrollment_key
left join discount
    on f_order.discount_fk = discount.discount_pk
left join discount as program_discount
    on f_order.program_discount_fk = program_discount.discount_pk
left join payment
    on
        f_order.order_id = payment.order_id
        and enrollment.platform_fk = payment.platform_fk
left join payment_method
    on payment.payment_method_fk = payment_method.payment_method_pk
left join d_user_payer
    on payment.user_fk = d_user_payer.user_pk
left join program
    on enrollment.program_fk = program.program_pk
left join discount_type
    on f_order.discount_type_fk = discount_type.discount_type_pk
left join discount_names
    on discount.discount_code = discount_names.discount_code
    and enrollment.platform_display = discount_names.platform
-- Both sources keep a deferred order on the run it was bought for.
left join enrollment_upgrades
    on f_order.order_id = enrollment_upgrades.order_id
    and enrollment.platform_display = enrollment_upgrades.platform
    and coalesce(f_order.deferred_from_courserun_readable_id, course_run.courserun_readable_id)
        = enrollment_upgrades.courserun_readable_id
    and d_user.email = enrollment_upgrades.user_email
left join order_emails
    on f_order.order_id = order_emails.order_id
    and enrollment.platform_display = order_emails.platform
    and coalesce(f_order.deferred_from_courserun_readable_id, course_run.courserun_readable_id)
        = order_emails.courserun_readable_id
    and d_user.email = order_emails.user_email
left join course_passed_counts
    on d_user.email = course_passed_counts.user_email
