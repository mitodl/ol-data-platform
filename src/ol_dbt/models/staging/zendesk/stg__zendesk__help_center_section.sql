with source as (
    select * from {{ source('ol_warehouse_raw_data','raw__thirdparty__zendesk_support__sections') }}
)

{{ deduplicate_raw_table(raw_table='raw__thirdparty__zendesk_support__sections', partition_columns = 'id') }}
, cleaned as (
    select
        id as section_id
        , category_id
        , parent_section_id
        , brand_id
        , url as section_api_url
        , html_url as section_url
        , name as section_name
        , description as section_description
        , locale as section_locale
        , source_locale as section_source_locale
        , position as section_position
        , {{ cast_timestamp_to_iso8601('created_at') }} as section_created_at
        , {{ cast_timestamp_to_iso8601('updated_at') }} as section_updated_at
    from most_recent_source
)

select * from cleaned
