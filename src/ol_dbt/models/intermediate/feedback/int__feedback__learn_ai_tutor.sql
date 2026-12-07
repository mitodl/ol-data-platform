with chatbot as (
    select * from {{ ref('int__learn_ai__chatbot') }}
)

, checkpoint_turns as (
    select
        cast(chatbot.djangocheckpoint_id as varchar) as source_record_ref
        , chatbot.chatsession_thread_id
        , chatbot.chatsession_agent
        , chatbot.chatsession_title
        , chatbot.chatsession_object_id
        , chatbot.user_global_id
        , chatbot.human_message
        , chatbot.rating as explicit_rating
        , chatbot.checkpoint_source
        , chatbot.checkpoint_type
        , coalesce(chatbot.checkpoint_created_on, chatbot.chatsession_created_on)
            as occurred_at
        , chatbot.chatsession_updated_on
        , chatbot.courserun_readable_id
        -- VideoGPTBot's object id is a transcript asset, so use the video it belongs to
        , case chatbot.chatsession_agent
            when 'TutorBot' then chatbot.chatsession_object_id
            when 'VideoGPTBot' then chatbot.video_block_id
        end as block_id
        , row_number() over (
            partition by chatbot.chatsession_thread_id
            order by chatbot.checkpoint_step nulls last, chatbot.djangocheckpoint_id nulls last
        ) as turn_index
    from chatbot
    where chatbot.human_message is not null
)

-- Pre-checkpoint history, same pattern as chatbot_usage_report.sql.
, tutorbot as (
    select
        *
        , {{ json_extract_scalar('tutorbot_chat_json', "'$'") }} as chat_json
    from {{ ref('int__learn_ai__tutorbot') }}
)

, tutorbot_history as (
    select
        *
        , {{ json_extract_json_array('chat_json', "'$.chat_history'") }} as chat_history
    from tutorbot
)

, tutorbot_flatten as (
    select
        tutorbot_history.tutorbotoutput_id
        , tutorbot_history.chatsession_thread_id
        , tutorbot_history.chatsession_agent
        , tutorbot_history.chatsession_title
        , tutorbot_history.edx_module_id
        , tutorbot_history.courserun_readable_id
        , tutorbot_history.user_global_id
        , tutorbot_history.chatsession_created_on
        , tutorbot_history.chatsession_updated_on
        , t.idx as message_index  -- noqa: RF01
        , case
            when {{ json_extract_scalar('t.element', "'$.type'") }} = 'HumanMessage'  -- noqa: RF01
                then {{ json_extract_scalar('t.element', "'$.content'") }}  -- noqa: RF01
        end as human_message
    from tutorbot_history
    cross join {{ unnest_with_ordinality('tutorbot_history.chat_history', 't', 'element', 'idx') }}  -- noqa: PRS
)

, tutorbot_deduplicated as (
    select
        tutorbotoutput_id
        , chatsession_thread_id
        , chatsession_agent
        , chatsession_title
        , edx_module_id
        , courserun_readable_id
        , user_global_id
        , chatsession_created_on
        , chatsession_updated_on
        , human_message
        , message_index
    from (
        select
            *
            , row_number() over (
                partition by chatsession_thread_id, human_message
                order by tutorbotoutput_id nulls last, message_index nulls last
            ) as message_occurrence
        from tutorbot_flatten
        where human_message is not null
    ) as subquery
    where message_occurrence = 1
)

, tutorbot_turns as (
    select
        {{ dbt.concat([
            "cast(tutorbot_deduplicated.tutorbotoutput_id as varchar)"
            , "'-'"
            , "cast(tutorbot_deduplicated.message_index as varchar)"
        ]) }} as source_record_ref
        , tutorbot_deduplicated.chatsession_thread_id
        , tutorbot_deduplicated.chatsession_agent
        , tutorbot_deduplicated.chatsession_title
        , tutorbot_deduplicated.edx_module_id as chatsession_object_id
        , tutorbot_deduplicated.user_global_id
        , tutorbot_deduplicated.human_message
        , cast(null as varchar) as explicit_rating
        , cast(null as varchar) as checkpoint_source
        , cast(null as varchar) as checkpoint_type
        , tutorbot_deduplicated.chatsession_created_on as occurred_at
        , tutorbot_deduplicated.chatsession_updated_on
        , tutorbot_deduplicated.courserun_readable_id
        , tutorbot_deduplicated.edx_module_id as block_id
        , row_number() over (
            partition by tutorbot_deduplicated.chatsession_thread_id
            order by tutorbot_deduplicated.message_index nulls last
        ) as turn_index
    from tutorbot_deduplicated
    left join chatbot
        on tutorbot_deduplicated.chatsession_thread_id = chatbot.chatsession_thread_id
    where chatbot.chatsession_thread_id is null
)

, human_turns as (
    select * from checkpoint_turns
    union all
    select * from tutorbot_turns
)

-- The chat doesn't say which platform, and edxorg and mitxonline share some readable
-- ids. Learn AI serves MITx Online courses, so prefer it; any other conflict stays null.
, course_run as (
    select
        courserun_readable_id
        , case
            when count(distinct platform) = 1 then min(platform)
            when count_if(platform = 'mitxonline') > 0 then 'mitxonline'
        end as platform
    from {{ ref('dim_course_run') }}
    group by courserun_readable_id
)

select
    'learn_ai_tutor' as source_slug
    , human_turns.occurred_at
    , human_turns.source_record_ref
    , human_turns.human_message as {{ adapter.quote('text') }}
    , human_turns.chatsession_title as title
    , human_turns.chatsession_thread_id as conversation_ref
    , human_turns.turn_index
    , human_turns.turn_index = 1 as is_conversation_opening
    , human_turns.user_global_id as subject_user_ref
    , cast(null as varchar) as source_url
    , 'chat' as channel_slug
    , human_turns.courserun_readable_id
    , human_turns.block_id
    -- Where the learner chatted, not the course's platform: every agent but
    -- CanvasSyllabusBot is served through MIT Learn.
    , case
        when human_turns.chatsession_agent != 'CanvasSyllabusBot' then 'mitlearn'
    end as platform
    , case human_turns.chatsession_agent
        when 'TutorBot' then 'courseware_block'
        when 'VideoGPTBot' then 'courseware_block'
        when 'SyllabusBot' then 'course'
        when 'CanvasSyllabusBot' then 'course'
        when 'ResourceRecommendationBot' then 'resource'
        -- A warn test on int__learn_ai__chatbot.chatsession_agent flags a new agent
        else 'unspecified'
    end as subject_type
    , human_turns.chatsession_object_id as subject_ref
    , cast(null as varchar) as subject_url
    , human_turns.explicit_rating
    , human_turns.occurred_at as created_at
    , human_turns.chatsession_updated_on as updated_at
    , {{ json_object_from_pairs([
        ['chatsession_agent', "human_turns.chatsession_agent"]
        , ['checkpoint_source', "human_turns.checkpoint_source"]
        , ['checkpoint_type', "human_turns.checkpoint_type"]
        , ['courserun_platform', "course_run.platform"]
    ]) }} as source_metadata
from human_turns
left join course_run
    on human_turns.courserun_readable_id = course_run.courserun_readable_id
-- MIT Learn sends each search to SearchSummaryBot as a fixed prompt, so its messages
-- are search terms, not feedback.
where {{ is_distinct_from('human_turns.chatsession_agent', "'SearchSummaryBot'") }}
