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
    , intermediate_products_view.product_price
    -- A migrated MicroMasters order points at a $1,000 product version created at the
    -- October 2022 migration, not a price it was sold at, and MicroMasters records no list
    -- price. So the order carries what its MicroMasters copy carried: the price paid, and
    -- no amount off.
    , case
        when orders.order_reference_number like 'MM-%' then lines.line_discounted_unit_price
        else versions.product_version_price
    end as line_price
    , lines.line_discounted_unit_price
    , intermediate_products_view.product_type
    , intermediate_products_view.product_id
    , intermediate_products_view.courserun_id
    , intermediate_products_view.program_id
    , intermediate_products_view.courserun_readable_id
    , intermediate_products_view.program_readable_id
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
        else versions.product_version_price - lines.line_discounted_unit_price
    end as discount_amount
from lines
inner join orders on lines.order_id = orders.order_id
inner join users on orders.order_purchaser_user_id = users.user_id
inner join versions on lines.product_version_id = versions.version_id
inner join intermediate_products_view on versions.version_object_id = intermediate_products_view.product_id
left join payments
    on orders.order_id = payments.order_id and payments.row_num = 1
left join discountredemptions
    on orders.order_id = discountredemptions.order_id and discountredemptions.row_num = 1
left join discounts on discountredemptions.discount_id = discounts.discount_id
