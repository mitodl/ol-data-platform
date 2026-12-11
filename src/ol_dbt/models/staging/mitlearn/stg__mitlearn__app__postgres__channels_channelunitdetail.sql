with source as (
    {{ live_raw_rows('raw__mitlearn__app__postgres__channels_channelunitdetail') }}
)

{{ deduplicate_raw_table(
    raw_table='raw__mitlearn__app__postgres__channels_channelunitdetail'
    , first_by='updated_on'
    , partition_columns='channel_id'
) }}

, cleaned as (
    select
        channel_id
        , unit_id as learningresourceofferor_code
        , {{ cast_timestamp_to_iso8601('created_on') }} as channelunitdetail_created_on
        , {{ cast_timestamp_to_iso8601('updated_on') }} as channelunitdetail_updated_on
    from most_recent_source
)

select * from cleaned
