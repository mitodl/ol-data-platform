with source as (
    {{ live_raw_rows('raw__mitlearn__app__postgres__learning_resources_learningresourceofferor') }}
)

{{ deduplicate_raw_table(
    raw_table='raw__mitlearn__app__postgres__learning_resources_learningresourceofferor'
    , first_by='updated_on'
    , partition_columns='code'
) }}

, cleaned as (
    select
        code as learningresourceofferor_code
        , name as learningresourceofferor_name
        , professional as learningresourceofferor_is_professional
        -- Learn added display_facet as not null, default true (2025-11-12, mit-learn
        -- #2692). Adding it touched no row's xmin, so the Airbyte xmin sync never
        -- re-read the offerors not edited since and their raw value is null.
        , coalesce(display_facet, true) as learningresourceofferor_display_facet
        , nullif(more_information, '') as learningresourceofferor_more_information_url
        , nullif(value_prop, '') as learningresourceofferor_value_prop
        , {{ cast_timestamp_to_iso8601('created_on') }} as learningresourceofferor_created_on
        , {{ cast_timestamp_to_iso8601('updated_on') }} as learningresourceofferor_updated_on
    from most_recent_source
)

select * from cleaned
