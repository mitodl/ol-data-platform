{{ config(
    materialized='incremental',
    unique_key=['product_pk', 'effective_date'],
    incremental_strategy='delete+insert',
    full_refresh=full_refresh_unless_production(),
    on_schema_change='append_new_columns'
) }}

with mitxonline_products as (
    select
        product_id
        , product_type
        , courserun_id
        , program_id
        , product_price
        , product_is_active
        , product_created_on
        , 'mitxonline' as platform
        , 'mitxonline' as platform_code
    from {{ ref('int__mitxonline__ecommerce_product') }}
)

, mitxpro_products as (
    select
        product_id
        , product_type
        , courserun_id
        , program_id
        , product_list_price as product_price
        , product_is_active
        , product_created_on
        , 'mitxpro' as platform
        , 'mitxpro' as platform_code
    from {{ ref('int__mitxpro__ecommerce_product') }}
)

, combined_products as (
    select * from mitxonline_products
    union all
    select * from mitxpro_products
)

-- Guard against dim_course_run SCD2 expiration gap: multiple is_current=true rows
-- for the same (source_id, platform) can fan out product rows. Pick the latest.
, dim_course_run as (
    select courserun_pk, source_id, platform_fk, platform
    from (
        select
            courserun_pk
            , source_id
            , platform_fk
            , platform
            , row_number() over (
                partition by source_id, platform
                order by effective_date desc nulls last
            ) as _row_num
        from {{ ref('dim_course_run') }}
        where is_current = true
    ) as subquery
    where _row_num = 1
)

, dim_program as (
    select program_pk, source_id, platform_fk, platform_code
    from {{ ref('dim_program') }}
)

-- dim_platform not in Phase 1-2, setting platform_fk to null

, dim_platform_lookup as (
    select platform_pk, platform_readable_id
    from {{ ref('dim_platform') }}
)

, products_with_fks as (
    select
        combined_products.*
        , dim_course_run.courserun_pk as courserun_fk
        , dim_program.program_pk as program_fk
        , dim_platform_lookup.platform_pk as platform_fk
        , {{ iso8601_to_date_key('product_created_on') }} as created_date_key
    from combined_products
    left join dim_course_run
        on combined_products.courserun_id = dim_course_run.source_id
        and combined_products.platform = dim_course_run.platform
    left join dim_program
        on cast(combined_products.program_id as varchar) = dim_program.source_id
        and combined_products.platform_code = dim_program.platform_code
    left join dim_platform_lookup
        on combined_products.platform = dim_platform_lookup.platform_readable_id
)

, incoming as (
    select distinct
        {{ dbt_utils.generate_surrogate_key([
            'cast(product_id as varchar)',
            'platform'
        ]) }} as product_pk
        , product_id as source_product_id
        , product_type
        , courserun_fk
        , program_fk
        , platform_fk
        , platform
        , product_price
        , 'USD' as product_currency
        , product_is_active
        , created_date_key
        , current_timestamp as effective_date
        , {{ null_timestamp() }} as end_date
        , true as is_current
    from products_with_fks
)

{% if is_incremental() %}
-- Track price and course run or program link changes with SCD Type 2
, unchanged_keys as (
    {{ scd2_unchanged_keys('incoming', this, ['source_product_id', 'platform'], ['product_price', 'courserun_fk', 'program_fk']) }}
)

, final as (
    select incoming.*
    from incoming
    where not exists (
        select 1
        from unchanged_keys
        where
            unchanged_keys.source_product_id = incoming.source_product_id
            and unchanged_keys.platform = incoming.platform
    )
)

-- Expire every current row of a changed key, including extra current rows left by
-- conflicting upstream copies
, records_to_expire as (
    select distinct
        existing.product_pk
        , existing.source_product_id
        , existing.product_type
        , existing.courserun_fk
        , existing.program_fk
        , existing.platform_fk
        , existing.platform
        , existing.product_price
        , existing.product_currency
        , existing.product_is_active
        , existing.created_date_key
        , existing.effective_date
        , current_timestamp as end_date
        , false as is_current
    from {{ this }} as existing
    inner join final as new_records
        on existing.source_product_id = new_records.source_product_id
        and existing.platform = new_records.platform
    where existing.is_current = true
)

, combined as (
    select * from final
    union all
    select * from records_to_expire
)

select * from combined
{% else %}
select * from incoming
{% endif %}
