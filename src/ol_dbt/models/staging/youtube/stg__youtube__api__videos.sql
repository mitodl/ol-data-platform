with source as (
    {{ live_raw_rows('raw__youtube__api__videos') }}
)

select
    video_id
    , snippet__channel_id                       as video_channel_id
    , snippet__title                            as video_title
    , snippet__localized__title                 as video_localized_title
    , snippet__description                      as video_description
    , snippet__thumbnails__high__url            as video_image_url
    , snippet__published_at                     as video_published_at
    , content_details__duration                 as video_duration
    , snippet__default_audio_language           as video_default_audio_language
    , snippet__default_language                 as video_default_language
    , _dlt_load_id                              as video_dlt_load_id
from source
where video_id is not null
