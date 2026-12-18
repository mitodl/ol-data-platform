with enrollments as (
    select
        enrollment_key
        , enrollment_id
        , order_id
        , platform
        , user_fk
        , program_fk
        , enrollment_is_active
        , enrollment_mode
        , enrollment_created_on
    from {{ ref('tfact_enrollment') }}
    where platform in ('mitxpro', 'mitxonline') and enrollment_type = 'program'
)

-- The program and its run come from the order line: dim_product keeps a product's old
-- program until its price changes, and tfact_order has no run
, xpro_orders as (
    select
        enrollment_orders.enrollment_key
        , order_programs.program_pk as program_fk
        , orders.order_id
        , order_dates.date as order_date
        , orders.line_price
        , orders.discount_amount
        , orders.order_total_price_paid
        , orders.order_tax_amount
        , orders.order_tax_rate
        , xpro_order_headers.order_tax_country_code
        , xpro_order_headers.order_tax_rate_name
        , program_runs.programrun_readable_id
        , program_runs.programrun_start_on
        , program_runs.programrun_end_on
    from {{ ref('tfact_enrollment_order') }} as enrollment_orders
    inner join {{ ref('tfact_order') }} as orders
        on enrollment_orders.order_fk = orders.order_key
    left join {{ ref('dim_date') }} as order_dates
        on orders.order_date_key = order_dates.date_key
    left join {{ ref('stg__mitxpro__app__postgres__ecommerce_order') }} as xpro_order_headers
        on orders.order_id = xpro_order_headers.order_id
    inner join {{ ref('int__mitxpro__ecommerce_line') }} as order_lines
        on orders.line_id = cast(order_lines.line_id as varchar)
    inner join {{ ref('dim_program') }} as order_programs
        on
            cast(order_lines.program_id as varchar) = order_programs.source_id
            and order_programs.platform_code = 'mitxpro'
    left join {{ ref('int__mitxpro__program_runs') }} as program_runs
        on order_lines.programrun_id = program_runs.programrun_id
    where orders.platform = 'mitxpro' and orders.order_state = 'fulfilled'
)

-- A learner can enroll in a program more than once; keep the enrollment with the newest order
, xpro_enrollments as (
    select
        enrollments.user_fk
        , enrollments.program_fk
        , enrollments.enrollment_created_on
        , xpro_orders.order_id
        , xpro_orders.order_date
        , xpro_orders.line_price
        , xpro_orders.discount_amount
        , xpro_orders.order_total_price_paid
        , xpro_orders.order_tax_amount
        , xpro_orders.order_tax_rate
        , xpro_orders.order_tax_country_code
        , xpro_orders.order_tax_rate_name
        , xpro_orders.programrun_readable_id
        , xpro_orders.programrun_start_on
        , xpro_orders.programrun_end_on
        , row_number() over (
            partition by enrollments.user_fk, enrollments.program_fk
            order by
                xpro_orders.order_id desc nulls last
                , enrollments.enrollment_created_on desc nulls last
                , enrollments.enrollment_id desc
        ) as row_num
    from enrollments
    -- A few xPRO enrollments have an order for a course run or another program; matching on
    -- program_fk leaves that payment out
    left join xpro_orders
        on
            enrollments.enrollment_key = xpro_orders.enrollment_key
            and enrollments.program_fk = xpro_orders.program_fk
            -- tfact_enrollment_order can match another order of the learner by product
            and enrollments.order_id = xpro_orders.order_id
    where enrollments.platform = 'mitxpro' and enrollments.enrollment_is_active = true
)

, mitxonline_enrollments as (
    select
        user_fk
        , program_fk
        , max(case when enrollment_mode = 'audit' then 0 else 1 end) as is_paid_mode
        , max(case when enrollment_is_active = true then 1 else 0 end) as has_active_enrollment
    from enrollments
    where platform = 'mitxonline'
    group by user_fk, program_fk
)

, xpro_compared as (
    select
        dim_user.mitxpro_application_user_id as source_user_id
        , dim_user.mitxonline_application_user_id as user_mitxonline_id
        -- The xPRO login email, not dim_user's email from the newest platform
        , lower(mitxpro_users.user_email) as user_email
        , xpro_programs.program_title
        , xpro_programs.program_readable_id as source_program_readable_id
        , {{ xpro_to_mitxonline_readable_id('xpro_programs.program_readable_id') }} as program_readable_id
        , cast(mitxonline_programs.source_id as bigint) as program_id
        , mitxonline_products.product_id
        , xpro_enrollments.enrollment_created_on
        , xpro_enrollments.order_id
        , xpro_enrollments.order_date
        , {{ xpro_to_mitxonline_readable_id('xpro_enrollments.programrun_readable_id') }} as programrun_readable_id
        , xpro_enrollments.programrun_start_on
        , xpro_enrollments.programrun_end_on
        , xpro_enrollments.line_price
        , xpro_enrollments.discount_amount
        , xpro_enrollments.order_total_price_paid
        , xpro_enrollments.order_tax_amount
        , xpro_enrollments.order_tax_rate
        , xpro_enrollments.order_tax_country_code
        , xpro_enrollments.order_tax_rate_name
        , case
            when mitxonline_enrollments.user_fk is null then 'new'
            -- The certificate import creates audit enrollments, with no order
            when
                xpro_enrollments.order_id is not null
                and mitxonline_enrollments.is_paid_mode = 0
                and mitxonline_enrollments.has_active_enrollment = 1
                then 'order_missing'
        end as migration_status
    from xpro_enrollments
    inner join {{ ref('dim_user') }} as dim_user
        on xpro_enrollments.user_fk = dim_user.user_pk
    inner join {{ ref('int__mitxpro__users') }} as mitxpro_users
        on dim_user.mitxpro_application_user_id = mitxpro_users.user_id
    inner join {{ ref('dim_program') }} as xpro_programs
        on xpro_enrollments.program_fk = xpro_programs.program_pk
    left join {{ ref('dim_program') }} as mitxonline_programs
        on
            {{ xpro_to_mitxonline_readable_id('xpro_programs.program_readable_id') }} = mitxonline_programs.program_readable_id
            and mitxonline_programs.platform_code = 'mitxonline'
    -- Not dim_product, which misses a product that is deactivated without a price change
    left join {{ ref('int__mitxonline__ecommerce_product') }} as mitxonline_products
        on
            cast(mitxonline_programs.source_id as bigint) = mitxonline_products.program_id
            and mitxonline_products.product_is_active = true
    left join mitxonline_enrollments
        on
            xpro_enrollments.user_fk = mitxonline_enrollments.user_fk
            and mitxonline_programs.program_pk = mitxonline_enrollments.program_fk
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
        , source_program_readable_id
        , program_readable_id
        , program_id
        , product_id
        , enrollment_created_on as programenrollment_created_on
        , order_id as source_order_id
        , order_date
        , programrun_readable_id
        , programrun_start_on
        , programrun_end_on
        , line_price as order_list_price
        , discount_amount as order_discount_amount
        , order_total_price_paid
        , order_tax_amount
        , order_tax_rate
        , order_tax_country_code
        , order_tax_rate_name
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
    , source_program_readable_id
    , program_readable_id
    , program_id
    , product_id
    , programenrollment_created_on
    , source_order_id
    , order_date
    , programrun_readable_id
    , programrun_start_on
    , programrun_end_on
    , order_list_price
    , order_discount_amount
    , order_total_price_paid
    , order_tax_amount
    , order_tax_rate
    , order_tax_country_code
    , order_tax_rate_name
from xpro_program_enrollments
