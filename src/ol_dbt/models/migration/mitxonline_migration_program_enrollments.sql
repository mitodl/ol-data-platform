-- tfact_enrollment has no xPRO program enrollments, so this reads the intermediate models.
-- A few xPRO enrollments point to an order for a course run or another program; matching
-- on program_id leaves that payment out.
with xpro_program_orders as (
    select
        order_lines.order_id
        , order_lines.line_id
        , order_lines.program_id
        , order_lines.product_price
        , orders.order_created_on
        , orders.couponpaymentversion_discount_type
        , orders.couponpaymentversion_discount_amount
        , orders.order_total_price_paid
        , orders.order_tax_amount
        , program_runs.programrun_readable_id
        , program_runs.programrun_start_on
        , program_runs.programrun_end_on
    from {{ ref('int__mitxpro__ecommerce_line') }} as order_lines
    inner join {{ ref('int__mitxpro__ecommerce_order') }} as orders
        on order_lines.order_id = orders.order_id
    left join {{ ref('int__mitxpro__program_runs') }} as program_runs
        on order_lines.programrun_id = program_runs.programrun_id
    where
        orders.order_state = 'fulfilled'
        and order_lines.program_id is not null
)

-- A learner can enroll in a program more than once; keep the enrollment with the newest order
, xpro_enrollments as (
    select
        enrollments.user_id
        , enrollments.program_id
        , enrollments.programenrollment_created_on
        , xpro_program_orders.order_id
        , xpro_program_orders.product_price
        , xpro_program_orders.order_created_on
        , xpro_program_orders.couponpaymentversion_discount_type
        , xpro_program_orders.couponpaymentversion_discount_amount
        , xpro_program_orders.order_total_price_paid
        , xpro_program_orders.order_tax_amount
        , xpro_program_orders.programrun_readable_id
        , xpro_program_orders.programrun_start_on
        , xpro_program_orders.programrun_end_on
        , row_number() over (
            partition by enrollments.user_id, enrollments.program_id
            order by
                xpro_program_orders.order_created_on desc nulls last
                , enrollments.programenrollment_created_on desc nulls last
                , enrollments.programenrollment_id desc
                , xpro_program_orders.line_id desc nulls last
        ) as row_num
    from {{ ref('int__mitxpro__programenrollments') }} as enrollments
    left join xpro_program_orders
        on
            enrollments.ecommerce_order_id = xpro_program_orders.order_id
            and enrollments.program_id = xpro_program_orders.program_id
    where enrollments.programenrollment_is_active = true
)

, xpro_compared as (
    select
        xpro_enrollments.user_id as source_user_id
        , dim_user.mitxonline_application_user_id as user_mitxonline_id
        -- The xPRO login email, not dim_user's email from the newest platform
        , lower(mitxpro_users.user_email) as user_email
        , xpro_programs.program_title
        , {{ xpro_to_mitxonline_readable_id('xpro_programs.program_readable_id') }} as program_readable_id
        , mitxonline_programs.program_id
        , mitxonline_products.product_id
        , xpro_enrollments.programenrollment_created_on
        , xpro_enrollments.order_id
        , xpro_enrollments.order_created_on
        , {{ xpro_to_mitxonline_readable_id('xpro_enrollments.programrun_readable_id') }} as programrun_readable_id
        , xpro_enrollments.programrun_start_on
        , xpro_enrollments.programrun_end_on
        , xpro_enrollments.product_price
        , xpro_enrollments.couponpaymentversion_discount_type
        , xpro_enrollments.couponpaymentversion_discount_amount
        , xpro_enrollments.order_total_price_paid
        , xpro_enrollments.order_tax_amount
        , case
            when mitxonline_enrollment.user_id is null then 'new'
            -- The certificate import creates audit enrollments, with no order
            when
                xpro_enrollments.order_id is not null
                and mitxonline_enrollment.programenrollment_enrollment_mode = 'audit'
                then 'order_missing'
        end as migration_status
    from xpro_enrollments
    inner join {{ ref('dim_user') }} as dim_user
        on xpro_enrollments.user_id = dim_user.mitxpro_application_user_id
    inner join {{ ref('int__mitxpro__users') }} as mitxpro_users
        on xpro_enrollments.user_id = mitxpro_users.user_id
    inner join {{ ref('int__mitxpro__programs') }} as xpro_programs
        on xpro_enrollments.program_id = xpro_programs.program_id
    left join {{ ref('int__mitxonline__programs') }} as mitxonline_programs
        on
            {{ xpro_to_mitxonline_readable_id('xpro_programs.program_readable_id') }}
            = mitxonline_programs.program_readable_id
    left join {{ ref('int__mitxonline__ecommerce_product') }} as mitxonline_products
        on
            mitxonline_programs.program_id = mitxonline_products.program_id
            and mitxonline_products.product_is_active = true
    left join {{ ref('int__mitxonline__programenrollments') }} as mitxonline_enrollment
        on
            dim_user.mitxonline_application_user_id = mitxonline_enrollment.user_id
            and mitxonline_programs.program_id = mitxonline_enrollment.program_id
    where
        xpro_enrollments.row_num = 1
        and dim_user.user_is_active_on_mitxpro = true
)

, xpro_program_enrollments as (
    select
        'xpro' as source
        , migration_status
        , source_user_id
        , user_mitxonline_id
        , user_email
        , program_title
        , program_readable_id
        , program_id
        , product_id
        , programenrollment_created_on
        , order_id as source_order_id
        , order_created_on
        , programrun_readable_id
        , programrun_start_on
        , programrun_end_on
        , product_price as order_list_price
        , couponpaymentversion_discount_type as order_discount_type
        , couponpaymentversion_discount_amount as order_discount_amount
        , order_total_price_paid
        , order_tax_amount
    from xpro_compared
    where migration_status is not null
)

-- Add each new source as a CTE and union all it here
select
    source
    , migration_status
    , source_user_id
    , user_mitxonline_id
    , user_email
    , program_title
    , program_readable_id
    , program_id
    , product_id
    , programenrollment_created_on
    , source_order_id
    , order_created_on
    , programrun_readable_id
    , programrun_start_on
    , programrun_end_on
    , order_list_price
    , order_discount_type
    , order_discount_amount
    , order_total_price_paid
    , order_tax_amount
from xpro_program_enrollments
