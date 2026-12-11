with source as (
    {{ live_raw_rows('raw__mitlearn__app__postgres__channels_channel') }}
)

{{ deduplicate_raw_table(
    raw_table='raw__mitlearn__app__postgres__channels_channel'
    , first_by='updated_on'
    , partition_columns='id'
) }}

, cleaned as (
    select
        id as channel_id
        , name as channel_name
        , title as channel_title
        , channel_type
        , published as channel_is_published
        , nullif(search_filter, '') as channel_search_filter
        , nullif(public_description, '') as channel_public_description
        , featured_list_id as channel_featured_list_id
        , {{ cast_timestamp_to_iso8601('created_on') }} as channel_created_on
        , {{ cast_timestamp_to_iso8601('updated_on') }} as channel_updated_on
    from most_recent_source
)

select * from cleaned
