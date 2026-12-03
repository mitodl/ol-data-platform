{#- The aliases mitxonline_discountredemption_columns() writes: a column added there has to be added here too. -#}
{%- set columns = [
    'discountredemption_id'
    , 'user_id'
    , 'discountredemption_timestamp'
    , 'order_id'
    , 'discount_id'
] -%}

with discountredemption as (
    select * from {{ ref('stg__mitxonline__app__postgres__ecommerce_discountredemption') }}
)

-- Deleting a discount in MITx Online deletes its redemptions, so the deleted
-- redemptions come back from the raw history and the orders keep their discount.
-- See int__mitxonline__ecommerce_discount.
, deleted_at_source as (
    select {{ mitxonline_discountredemption_columns() }}
    from {{ ref('snapshot_raw__mitxonline__app__postgres__ecommerce_discountredemption') }}
    where
        dbt_is_deleted = 'True'
        and dbt_valid_to is null
        and id not in (select discountredemption.discountredemption_id from discountredemption)
)

select
    {{ columns | join('\n    , ') }}
    , false as discountredemption_is_deleted_at_source
from discountredemption

union all

select
    {{ columns | join('\n    , ') }}
    , true as discountredemption_is_deleted_at_source
from deleted_at_source
