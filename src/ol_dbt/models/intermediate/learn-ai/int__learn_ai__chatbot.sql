with chatsession as (
    select * from {{ ref('stg__learn_ai__app__postgres__chatbots_userchatsession') }}
)

, djangocheckpoint as (
    select * from {{ ref('stg__learn_ai__app__postgres__chatbots_djangocheckpoint') }}
)

, responserating as (
    select * from {{ ref('stg__learn_ai__app__postgres__chatbots_chatresponserating') }}
)

, users as (
    select * from {{ ref('stg__learn_ai__app__postgres__users_user') }}
)

-- Joined per session, not per checkpoint: the per-checkpoint join lost rows, which
-- assert_learn_ai_chatbot_keeps_every_checkpoint catches.
, chatsession_with_user as (
    select
        chatsession.*
        , users.user_email
        , users.user_full_name
        , users.user_username
        , users.user_global_id
    from chatsession
    left join users on chatsession.user_id = users.user_id
)

, video as (
    select distinct
        courserun_readable_id
        , block_id
        , retrieved_at
        , {{ json_query_string('block_metadata', "'$.transcripts.en'") }} as transcript_id
    from {{ ref('dim_course_content') }}
    where block_category = 'video'
)

, video_transcript as (
    select
        chatsession_object_id
        , {{ dbt.concat(["'course-v1:'", "replace(split_part(chatsession_object_id, '+type@asset+block@', 1), 'asset-v1:', '')"]) }}
            as courserun_readable_id
        , split_part(chatsession_object_id, '+type@asset+block@', 2) as transcript_id
    from chatsession
    where chatsession_object_id like 'asset-v1:%+type@asset+block@%'
    group by chatsession_object_id
)

-- Joined on equality: a LIKE join pairs every session with every video, and StarRocks
-- ran out of memory on it.
, videos_with_ranking as (
    select
        video.courserun_readable_id
        , video.block_id
        , video_transcript.chatsession_object_id
        , row_number() over (
            partition by video_transcript.chatsession_object_id
            order by video.retrieved_at asc nulls last, video.block_id asc nulls last
        ) as row_num
    from video_transcript
    inner join video
        on
            video_transcript.transcript_id = video.transcript_id
            and video_transcript.courserun_readable_id = video.courserun_readable_id
)

, problem as (
    select * from {{ ref('dim_problem') }}
)

select
    djangocheckpoint.djangocheckpoint_id
    , djangocheckpoint.checkpoint_id
    , djangocheckpoint.chatsession_thread_id
    , chatsession.chatsession_agent
    , chatsession.chatsession_title
    , chatsession.chatsession_object_id
    , chatsession.user_id
    , chatsession.user_email
    , chatsession.user_full_name
    , chatsession.user_username
    , chatsession.user_global_id
    , djangocheckpoint.checkpoint_source
    , djangocheckpoint.checkpoint_step
    , djangocheckpoint.human_message
    , djangocheckpoint.agent_message
    , djangocheckpoint.checkpoint_json
    , djangocheckpoint.checkpoint_metadata
    , djangocheckpoint.parent_checkpoint_id
    , djangocheckpoint.checkpoint_namespace
    , djangocheckpoint.checkpoint_type
    , responserating.rating
    , responserating.rating_reason
    , djangocheckpoint.checkpoint_created_on
    , chatsession.chatsession_created_on
    , chatsession.chatsession_updated_on
    , coalesce(
        chatsession.canvas_course_id
        , videos_with_ranking.courserun_readable_id
        , problem.courserun_readable_id
    ) as courserun_readable_id
    , videos_with_ranking.block_id as video_block_id
from djangocheckpoint
inner join chatsession_with_user as chatsession
    on djangocheckpoint.chatsession_thread_id = chatsession.chatsession_thread_id
left join responserating on djangocheckpoint.djangocheckpoint_id = responserating.djangocheckpoint_id
left join videos_with_ranking
    on
        chatsession.chatsession_object_id = videos_with_ranking.chatsession_object_id
        and videos_with_ranking.row_num = 1
left join problem on chatsession.chatsession_object_id = problem.problem_block_pk
