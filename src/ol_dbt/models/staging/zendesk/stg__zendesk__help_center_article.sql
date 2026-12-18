with source as (
    select * from {{ source('ol_warehouse_raw_data','raw__thirdparty__zendesk_support__articles') }}
)

{{ deduplicate_raw_table(raw_table='raw__thirdparty__zendesk_support__articles', partition_columns = 'id') }}
, cleaned as (
    select
        id as article_id
        , section_id
        , brand_id
        , author_id as article_author_user_id
        , url as article_api_url
        , html_url as article_url
        , title as article_title
        , body as article_body_html
        , draft as article_is_draft
        , user_segment_id as article_user_segment_id
        , permission_group_id as article_permission_group_id
        , locale as article_locale
        , source_locale as article_source_locale
        , outdated as article_is_outdated
        , promoted as article_is_promoted
        , position as article_position
        , vote_sum as article_vote_sum
        , vote_count as article_vote_count
        , label_names as article_label_names
        , comments_disabled as article_comments_disabled
        , {{ cast_timestamp_to_iso8601('created_at') }} as article_created_at
        , {{ cast_timestamp_to_iso8601('updated_at') }} as article_updated_at
        , {{ cast_timestamp_to_iso8601('edited_at') }} as article_edited_at
    from most_recent_source
)

select * from cleaned
