{#-
    The staging columns of a MITx Online ecommerce_discount,
    ecommerce_discountredemption or ecommerce_discountproduct row, selected
    from raw-shaped rows. Staging applies them to the live raw table, and the
    intermediate models to the records the raw history snapshot recorded as
    deleted at the source, so a discount an order redeemed keeps its staging
    shape after MITx Online deletes it.
-#}
{% macro mitxonline_discount_columns() %}
    id as discount_id
    -- MITx Online stores the amount as numeric(20, 5)
    , cast(amount as decimal(38, 5)) as discount_amount
    , discount_code
    , discount_type
    , max_redemptions as discount_max_redemptions
    , redemption_type as discount_redemption_type
    , payment_type as discount_source
    , case
        when discount_type = 'percent-off'
            then concat({{ format_fixed_decimal('amount') }}, '%')
        when discount_type = 'dollars-off'
            then concat('$', {{ format_fixed_decimal('amount') }})
        when discount_type = 'fixed-price'
            then concat('Fixed Price: ', {{ format_fixed_decimal('amount') }})
        -- The amount is resolved per learner at checkout; the discount stores 0
        when discount_type = 'paid-amount-off'
            then 'Paid Amount Off'
    end as discount_amount_text
    ,{{ cast_timestamp_to_iso8601('created_on') }} as discount_created_on
    ,{{ cast_timestamp_to_iso8601('updated_on') }} as discount_updated_on
    ,{{ cast_timestamp_to_iso8601('activation_date') }} as discount_activated_on
    ,{{ cast_timestamp_to_iso8601('expiration_date') }} as discount_expires_on
{% endmacro %}


{% macro mitxonline_discountredemption_columns() %}
    id as discountredemption_id
    , redeemed_by_id as user_id
    , redeemed_order_id as order_id
    , redeemed_discount_id as discount_id
    ,{{ cast_timestamp_to_iso8601('redemption_date') }} as discountredemption_timestamp
{% endmacro %}


{% macro mitxonline_discountproduct_columns() %}
    id as discountproduct_id
    , product_id
    , discount_id
    ,{{ cast_timestamp_to_iso8601('created_on') }} as discountproduct_created_on
    ,{{ cast_timestamp_to_iso8601('updated_on') }} as discountproduct_updated_on
{% endmacro %}
