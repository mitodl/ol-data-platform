with source as (

    {{ live_raw_rows('raw__mitxonline__app__postgres__ecommerce_discountproduct') }}

)

{{ deduplicate_raw_table(raw_table='raw__mitxonline__app__postgres__ecommerce_discountproduct', partition_columns='id') }}

, renamed as (

    select
        {{ mitxonline_discountproduct_columns() }}
    from most_recent_source

)

select * from renamed
