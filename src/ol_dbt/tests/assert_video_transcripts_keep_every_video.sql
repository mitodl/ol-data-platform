{{ config(
    error_if='>0',
    meta={'dagster': {'ref': {'name': 'int__youtube__video_transcripts'}}},
) }}
-- Every video with OCW transcript text or a fetched YouTube caption track must reach
-- int__youtube__video_transcripts. Galaxy's partitioned hash join silently dropped
-- whole pages of rows carrying large text, so this recounts the videos without
-- selecting the text.
with expected as (
    select youtube_id
    from {{ ref('int__ocw__content_files') }}
    where
        youtube_id is not null
        and content != ''

    union

    select tracks.video_id as youtube_id
    from {{ ref('stg__youtube__api__transcripts') }} as tracks
    inner join {{ ref('stg__youtube__api__videos') }} as videos
        on tracks.video_id = videos.video_id
    where
        not tracks.transcript_is_status_row
        and tracks.transcript_fetch_status = 'fetched'
        and tracks.transcript_text != ''
)

select expected.youtube_id
from expected
left join {{ ref('int__youtube__video_transcripts') }} as built
    on expected.youtube_id = built.youtube_id
where built.youtube_id is null
