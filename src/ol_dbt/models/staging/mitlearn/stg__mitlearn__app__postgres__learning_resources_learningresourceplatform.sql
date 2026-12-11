with source as (
    {{ live_raw_rows('raw__mitlearn__app__postgres__learning_resources_learningresourceplatform') }}
)

{{ deduplicate_raw_table(
    raw_table='raw__mitlearn__app__postgres__learning_resources_learningresourceplatform'
    , first_by='updated_on'
    , partition_columns='code'
) }}

, cleaned as (
    select
        code as learningresourceplatform_code
        , name as learningresourceplatform_name
        , nullif(url, '') as learningresourceplatform_url
        , is_edx as learningresourceplatform_is_edx
        , has_content_files as learningresourceplatform_has_content_files
        , {{ cast_timestamp_to_iso8601('created_on') }} as learningresourceplatform_created_on
        , {{ cast_timestamp_to_iso8601('updated_on') }} as learningresourceplatform_updated_on
    from most_recent_source
)

select * from cleaned
