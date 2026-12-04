with combined_video_engagements as (
    select * from {{ ref('marts__combined_video_engagements') }}
)

, latest_course_content as (
    select * from {{ ref('dim_course_content') }}
    where is_latest = true
)

-- Counted from the course structure so that videos nobody played still count. total_video_count
-- counts titles to match distinct_video_titles_played. chapter_video_count counts video blocks by the
-- last segment of the block id, the video_id the mart's events carry, to match distinct_videos_played.
, video_counts_by_chapter as (
    select
        {{ platform_display_name('videos.platform') }} as platform
        , videos.courserun_readable_id
        , chapters.block_title as chapter_title
        , count(distinct videos.block_title) as total_video_count
        , count(distinct {{ element_at_array('split(videos.block_id, \'@\')', -1) }}) as chapter_video_count
    from latest_course_content as videos
    inner join latest_course_content as chapters
        on videos.platform = chapters.platform
        and videos.courserun_readable_id = chapters.courserun_readable_id
        and videos.chapter_block_id = chapters.block_id
        and chapters.block_category = 'chapter'
    where videos.block_category = 'video'
    group by
        videos.platform
        , videos.courserun_readable_id
        , chapters.block_title
)

select
    combined_video_engagements.user_email
    , combined_video_engagements.chapter_title
    , combined_video_engagements.courserun_readable_id
    , video_counts_by_chapter.total_video_count
    , combined_video_engagements.platform
    , combined_video_engagements.courserun_is_current
    , combined_video_engagements.course_readable_id
    , count(distinct combined_video_engagements.video_title) as distinct_video_titles_played
    -- Old name, removed once the Superset charts read distinct_video_titles_played.
    , count(distinct combined_video_engagements.video_title) as user_watched_video_count
    , max(combined_video_engagements.video_index) as max_video_index
    , video_counts_by_chapter.chapter_video_count
    , count(distinct combined_video_engagements.video_id) as distinct_videos_played
from combined_video_engagements
left join video_counts_by_chapter
    on combined_video_engagements.platform = video_counts_by_chapter.platform
    and combined_video_engagements.courserun_readable_id = video_counts_by_chapter.courserun_readable_id
    and combined_video_engagements.chapter_title = video_counts_by_chapter.chapter_title
where
    combined_video_engagements.video_event_type = 'play_video'
    and combined_video_engagements.chapter_title is not null
group by
    combined_video_engagements.user_email
    , combined_video_engagements.chapter_title
    , combined_video_engagements.courserun_readable_id
    , video_counts_by_chapter.total_video_count
    , combined_video_engagements.platform
    , combined_video_engagements.courserun_is_current
    , combined_video_engagements.course_readable_id
    , video_counts_by_chapter.chapter_video_count
