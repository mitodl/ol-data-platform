{{ config(
    error_if='>0',
    meta={'dagster': {'ref': {'name': 'dim_video'}}},
) }}
-- data_detail_video joins dim_video on platform, course run and the block id's hash,
-- not on the (platform, video_block_pk) key dim_video is tested unique on, and it has
-- no unique test of its own (two seeks in the same second share every column). A second
-- dim_video row for that key would duplicate the video's events in the report.
select
    platform
    , courserun_readable_id
    , substring(video_block_pk, {{ string_position("'block@'", 'video_block_pk') }} + 6) as video_block_id
    , count(*) as dim_video_rows
from {{ ref('dim_video') }}
group by
    platform
    , courserun_readable_id
    , substring(video_block_pk, {{ string_position("'block@'", 'video_block_pk') }} + 6)
having count(*) > 1
