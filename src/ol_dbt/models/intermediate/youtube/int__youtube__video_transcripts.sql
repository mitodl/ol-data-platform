{#
  One row per YouTube video with transcript text. The text is OCW's transcript
  file when an OCW resource of the video has extracted text, else a YouTube
  caption track. On a sample of 18 OCW-channel videos (2026-11-20), OCW's text
  matched YouTube's uploaded English captions (0.98 to 1.00 similarity) and was
  better than YouTube's ASR track.

  OCW: the text int__ocw__content_files gives the video's resource, the same
  rule the YouTube captions fetch uses to skip a video, so a video is covered by
  one source or the other. A video several OCW resources show (one course
  reusing another's lectures, or a video listed twice in one course) takes the
  newest course's copy by year, then course_slug and content_file_key, since
  courses edit their copies of a shared transcript.

  YouTube: a fetched caption track of a video the YouTube ingest still lists.
  The track in the video's language (its default audio language, else its
  default language) comes first, matched on the primary subtag, then an
  uploaded track before YouTube's ASR track, then the exact language (en-US
  before en for an en-US video), then English.

  Each pick is made on keys alone and the text joined back by key, with the
  small key table broadcast. Galaxy's partitioned hash join drops whole pages of
  rows that carry large text (see stg__openedx__s3__course_text_snapshots), and
  a full outer join can't be broadcast, so the two sources are put together
  with union all. assert_video_transcripts_keep_every_video recounts the videos.
#}
{{ config(pre_hook="{{ trino_session_property('join_distribution_type', 'BROADCAST') }}") }}

with ocw_courses as (
    select
        course_slug
        , {{ try_cast('course_year', 'integer') }} as course_year
    from {{ ref('int__ocw__live_courses') }}
)

, ocw_resources as (
    select
        content_files.youtube_id
        , content_files.content_file_key
        , count(*) over (partition by content_files.youtube_id) as resource_count
        , row_number() over (
            partition by content_files.youtube_id
            order by
                ocw_courses.course_year desc nulls last
                , content_files.course_slug asc nulls last
                , content_files.content_file_key asc nulls last
        ) as resource_rank
    from {{ ref('int__ocw__content_files') }} as content_files
    left join ocw_courses
        on content_files.course_slug = ocw_courses.course_slug
    where
        content_files.youtube_id is not null
        and content_files.content != ''
)

, ocw_picks as (
    select
        youtube_id
        , content_file_key
        , resource_count
    from ocw_resources
    where resource_rank = 1
)

, videos as (
    select
        video_id
        , coalesce(video_default_audio_language, video_default_language) as video_language
    from {{ ref('stg__youtube__api__videos') }}
)

, youtube_tracks as (
    select
        tracks.video_id as youtube_id
        , tracks.transcript_language_code
        , tracks.transcript_is_generated
        , count(*) over (partition by tracks.video_id) as track_count
        , row_number() over (
            partition by tracks.video_id
            order by
                case
                    when
                        {{ split_part_or_null('lower(tracks.transcript_language_code)', "'-'", 1) }}
                        = {{ split_part_or_null('lower(videos.video_language)', "'-'", 1) }}
                        then 0
                    else 1
                end asc nulls last
                , case when tracks.transcript_is_generated then 1 else 0 end asc nulls last
                , case
                    when lower(tracks.transcript_language_code) = lower(videos.video_language) then 0
                    else 1
                end asc nulls last
                , case when lower(tracks.transcript_language_code) like 'en%' then 0 else 1 end asc nulls last
                , tracks.transcript_language_code asc nulls last
        ) as track_rank
    from {{ ref('stg__youtube__api__transcripts') }} as tracks
    inner join videos
        on tracks.video_id = videos.video_id
    where
        not tracks.transcript_is_status_row
        and tracks.transcript_fetch_status = 'fetched'
        and tracks.transcript_text != ''
)

, youtube_picks as (
    select
        youtube_id
        , transcript_language_code
        , transcript_is_generated
        , track_count
    from youtube_tracks
    where track_rank = 1
)

, youtube_texts as (
    select
        youtube_picks.youtube_id
        , tracks.transcript_text
        , tracks.transcript_language_code
        , tracks.transcript_is_generated
        , tracks.transcript_caption_id
        , tracks.transcript_fetched_at
        , youtube_picks.track_count
    from {{ ref('stg__youtube__api__transcripts') }} as tracks
    inner join youtube_picks
        on
            tracks.video_id = youtube_picks.youtube_id
            and tracks.transcript_language_code = youtube_picks.transcript_language_code
            and tracks.transcript_is_generated = youtube_picks.transcript_is_generated
)

, ocw_videos as (
    select
        ocw_picks.youtube_id
        , 'ocw' as transcript_source
        , content_files.content as transcript_text
        , content_files.transcript_language
        , cast(null as boolean) as transcript_is_generated
        , content_files.course_slug as ocw_course_slug
        , content_files.content_file_key as ocw_content_file_key
        , content_files.retrieved_on as ocw_retrieved_on
        , ocw_picks.resource_count as ocw_resource_count
        , youtube_picks.track_count as youtube_track_count
    from {{ ref('int__ocw__content_files') }} as content_files
    inner join ocw_picks
        on content_files.content_file_key = ocw_picks.content_file_key
    left join youtube_picks
        on ocw_picks.youtube_id = youtube_picks.youtube_id
)

, youtube_videos as (
    select
        youtube_texts.youtube_id
        , 'youtube' as transcript_source
        , youtube_texts.transcript_text
        , youtube_texts.transcript_language_code as transcript_language
        , youtube_texts.transcript_is_generated
        , cast(null as varchar) as ocw_course_slug
        , cast(null as varchar) as ocw_content_file_key
        , youtube_texts.transcript_caption_id as youtube_caption_id
        , youtube_texts.transcript_fetched_at as youtube_fetched_at
        , youtube_texts.track_count as youtube_track_count
    from youtube_texts
    left join ocw_picks
        on youtube_texts.youtube_id = ocw_picks.youtube_id
    where ocw_picks.youtube_id is null
)

select
    youtube_id
    , transcript_source
    , transcript_text
    , transcript_language
    , transcript_is_generated
    , ocw_course_slug
    , ocw_content_file_key
    , ocw_retrieved_on
    , ocw_resource_count
    , cast(null as varchar) as youtube_caption_id
    , {{ null_timestamptz() }} as youtube_fetched_at
    , coalesce(youtube_track_count, 0) as youtube_track_count
from ocw_videos

union all

select
    youtube_id
    , transcript_source
    , transcript_text
    , transcript_language
    , transcript_is_generated
    , ocw_course_slug
    , ocw_content_file_key
    , cast(null as varchar) as ocw_retrieved_on
    , 0 as ocw_resource_count
    , youtube_caption_id
    , youtube_fetched_at
    , youtube_track_count
from youtube_videos
