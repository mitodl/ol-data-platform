with source as (
    select * from {{ source('ol_warehouse_raw_data','raw__thirdparty__zendesk_support__categories') }}
)

{{ deduplicate_raw_table(raw_table='raw__thirdparty__zendesk_support__categories', partition_columns = 'id') }}
, cleaned as (
    select
        id as category_id
        , brand_id
        , url as category_api_url
        , html_url as category_url
        , name as category_name
        , description as category_description
        , locale as category_locale
        , source_locale as category_source_locale
        , position as category_position
        , {{ cast_timestamp_to_iso8601('created_at') }} as category_created_at
        , {{ cast_timestamp_to_iso8601('updated_at') }} as category_updated_at
    from most_recent_source
)

select * from cleaned
