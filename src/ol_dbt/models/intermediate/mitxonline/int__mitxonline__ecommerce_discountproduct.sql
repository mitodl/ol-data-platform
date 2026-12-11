{#- The aliases mitxonline_discountproduct_columns() writes: a column added there has to be added here too. -#}
{%- set columns = [
    'discountproduct_id'
    , 'discountproduct_created_on'
    , 'discountproduct_updated_on'
    , 'product_id'
    , 'discount_id'
] -%}

with discountproduct as (
    select * from {{ ref('stg__mitxonline__app__postgres__ecommerce_discountproduct') }}
)

, deleted_discount as (
    select discount_id
    from {{ ref('int__mitxonline__ecommerce_discount') }}
    where discount_is_deleted_at_source
)

-- A discount with no product links applies to every product, so a deleted discount
-- brought back by int__mitxonline__ecommerce_discount gets its deleted links back too.
-- Only those: a link removed from a discount that is still live stays removed.
, deleted_at_source as (
    select {{ mitxonline_discountproduct_columns() }}
    from {{ ref('snapshot_raw__mitxonline__app__postgres__ecommerce_discountproduct') }}
    where
        dbt_is_deleted = 'True'
        and dbt_valid_to is null
        and discount_id in (select deleted_discount.discount_id from deleted_discount)
        and id not in (select discountproduct.discountproduct_id from discountproduct)
)

select
    {{ columns | join('\n    , ') }}
    , false as discountproduct_is_deleted_at_source
from discountproduct

union all

select
    {{ columns | join('\n    , ') }}
    , true as discountproduct_is_deleted_at_source
from deleted_at_source
