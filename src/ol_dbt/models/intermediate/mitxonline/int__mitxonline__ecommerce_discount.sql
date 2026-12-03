{#- The aliases mitxonline_discount_columns() writes: a column added there has to be added here too. -#}
{%- set columns = [
    'discount_id'
    , 'discount_amount'
    , 'discount_amount_text'
    , 'discount_created_on'
    , 'discount_updated_on'
    , 'discount_code'
    , 'discount_type'
    , 'discount_activated_on'
    , 'discount_expires_on'
    , 'discount_max_redemptions'
    , 'discount_redemption_type'
    , 'discount_source'
] -%}

with discount as (
    select * from {{ ref('stg__mitxonline__app__postgres__ecommerce_discount') }}
)

-- MITx Online deletes discounts that orders redeemed, along with their redemptions,
-- so the deleted records come back from the raw history and every order's discount
-- stays resolvable. The anti-join covers staging being built from a newer load than
-- the snapshot.
, deleted_at_source as (
    select {{ mitxonline_discount_columns() }}
    from {{ ref('snapshot_raw__mitxonline__app__postgres__ecommerce_discount') }}
    where
        dbt_is_deleted = 'True'
        and dbt_valid_to is null
        and id not in (select discount.discount_id from discount)
)

select
    {{ columns | join('\n    , ') }}
    , false as discount_is_deleted_at_source
from discount

union all

select
    {{ columns | join('\n    , ') }}
    , true as discount_is_deleted_at_source
from deleted_at_source
