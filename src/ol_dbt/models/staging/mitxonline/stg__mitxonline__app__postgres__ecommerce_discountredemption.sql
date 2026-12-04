with source as (

    {{ live_raw_rows('raw__mitxonline__app__postgres__ecommerce_discountredemption') }}

)

{{ deduplicate_raw_table(raw_table='raw__mitxonline__app__postgres__ecommerce_discountredemption', partition_columns='id') }}

, renamed as (

    select
        {{ mitxonline_discountredemption_columns() }}
    from most_recent_source

)

select * from renamed
