with source as (
    {{ live_raw_rows('raw__youtube__api__transcripts') }}
)

select
    video_id
    , coalesce(language_code, '') = ''          as transcript_is_status_row
    , nullif(language_code, '')                 as transcript_language_code
    , is_generated                              as transcript_is_generated
    , caption_id                                as transcript_caption_id
    , track_name                                as transcript_track_name
    , track_last_updated                        as transcript_track_last_updated
    , fetch_status                              as transcript_fetch_status
    , transcript                                as transcript_text
    , listed_tracks                             as transcript_listed_tracks
    , fetched_at                                as transcript_fetched_at
    , _dlt_load_id                              as transcript_dlt_load_id
from source
where video_id is not null
