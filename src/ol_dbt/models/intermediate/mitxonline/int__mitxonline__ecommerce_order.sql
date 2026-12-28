with lines as (
    select * from {{ ref('stg__mitxonline__app__postgres__ecommerce_line') }}
)

, contenttypes as (
    select * from {{ ref('stg__mitxonline__app__postgres__django_contenttype') }}
)

, versions as (
    select
        *
        , cast(
            {{ json_query_string('version_object_serialized_data', "'$[0].fields.price'") }} as decimal(38, 2)
        ) as product_version_price
        , cast(
            {{ json_query_string('version_object_serialized_data', "'$[0].fields.content_type'") }} as integer
        ) as product_contenttype_id
        , cast(
            {{ json_query_string('version_object_serialized_data', "'$[0].fields.object_id'") }} as integer
        ) as product_object_id
    from {{ ref('stg__mitxonline__app__postgres__reversion_version') }}
    where
        contenttype_id in (
            select contenttypes.contenttype_id
            from
                contenttypes
            where contenttypes.contenttype_full_name = 'ecommerce_product'
        )
)

, orders as (
    select *
    from {{ ref('stg__mitxonline__app__postgres__ecommerce_order') }}
)

, users as (
    select * from {{ ref('int__mitxonline__users') }}
)

, intermediate_products_view as (
    select * from {{ ref('int__mitxonline__ecommerce_product') }}
)

-- What each product version sold. A product deleted in MITx Online is in neither the app
-- nor intermediate_products_view, so what its orders bought comes from the version.
, version_products as (
    select
        versions.version_id
        , coalesce(products.product_id, versions.version_object_id) as product_id
        , versions.product_version_price
        , coalesce(products.product_price, versions.product_version_price) as product_price
        , coalesce(products.product_type, case contenttypes.contenttype_full_name
            when 'courses_courserun' then 'course run'
            when 'courses_program' then 'program'
        end) as product_type
        , coalesce(products.courserun_id, case contenttypes.contenttype_full_name
            when 'courses_courserun' then versions.product_object_id
        end) as courserun_id
        , coalesce(products.program_id, case contenttypes.contenttype_full_name
            when 'courses_program' then versions.product_object_id
        end) as program_id
        , coalesce(products.courserun_readable_id, courseruns.courserun_readable_id) as courserun_readable_id
        , coalesce(products.program_readable_id, programs.program_readable_id) as program_readable_id
    from versions
    left join intermediate_products_view as products on versions.version_object_id = products.product_id
    left join contenttypes
        on products.product_id is null and versions.product_contenttype_id = contenttypes.contenttype_id
    left join {{ ref('stg__mitxonline__app__postgres__courses_courserun') }} as courseruns
        on
            contenttypes.contenttype_full_name = 'courses_courserun'
            and versions.product_object_id = courseruns.courserun_id
    left join {{ ref('stg__mitxonline__app__postgres__courses_program') }} as programs
        on
            contenttypes.contenttype_full_name = 'courses_program'
            and versions.product_object_id = programs.program_id
)

, discounts as (
    select * from {{ ref('int__mitxonline__ecommerce_discount') }}
)

---- this table doesn't have constraint so apply additional logic here as there should be only one discount
---- that's actually applied to an order

, discountredemptions as (
    select
        *
        , row_number() over (
            partition by order_id
            -- a redemption still in MITx Online wins over one it deleted
            order by discountredemption_is_deleted_at_source asc nulls last, discountredemption_timestamp desc
        ) as row_num
    from {{ ref('int__mitxonline__ecommerce_discountredemption') }}

)

---- small amounts of duplicated payments for the same order. For those, we pick the most recent one
, payments as (
    select
        *
        , row_number() over (
            partition by order_id
            order by transaction_created_on desc
        ) as row_num
    from {{ ref('int__mitxonline__ecommerce_transaction') }}
    where transaction_type = 'payment'
)

select
    orders.order_id
    , orders.order_state
    , orders.order_created_on
    , orders.order_updated_on
    , orders.order_reference_number
    , orders.order_total_price_paid
    , orders.order_payment_processor
    , users.user_id
    , users.user_username
    , users.user_full_name
    , users.user_email
    , lines.line_id
    , lines.product_version_id
    , version_products.product_price
    -- A migrated MicroMasters order points at a $1,000 product version created at the
    -- October 2022 migration, not a price it was sold at, and MicroMasters records no list
    -- price. So the order carries what its MicroMasters copy carried: the price paid, and
    -- no amount off.
    , case
        when orders.order_reference_number like 'MM-%' then lines.line_discounted_unit_price
        else version_products.product_version_price
    end as line_price
    , lines.line_discounted_unit_price
    , version_products.product_type
    , version_products.product_id
    , version_products.courserun_id
    , version_products.program_id
    , version_products.courserun_readable_id
    , version_products.program_readable_id
    , discounts.discount_source
    , discounts.discount_redemption_type
    , discounts.discount_id
    , discounts.discount_code
    , discounts.discount_amount_text
    , payments.transaction_id
    , payments.transaction_authorization_code as payment_authorization_code
    , payments.transaction_payment_method as payment_method
    , payments.transaction_readable_identifier as payment_transaction_id
    , payments.transaction_reference_number as payment_req_reference_number
    , payments.transaction_bill_to_address_state as payment_bill_to_address_state
    , payments.transaction_bill_to_address_country as payment_bill_to_address_country
    , case
        when orders.order_state in ('fulfilled', 'refunded')
            then discountredemptions.discountredemption_timestamp
    end as discountredemption_timestamp
    , case
        when orders.order_reference_number like 'MM-%' then null
        else version_products.product_version_price - lines.line_discounted_unit_price
    end as discount_amount
from lines
inner join orders on lines.order_id = orders.order_id
inner join users on orders.order_purchaser_user_id = users.user_id
inner join version_products on lines.product_version_id = version_products.version_id
left join payments
    on orders.order_id = payments.order_id and payments.row_num = 1
left join discountredemptions
    on orders.order_id = discountredemptions.order_id and discountredemptions.row_num = 1
left join discounts on discountredemptions.discount_id = discounts.discount_id
