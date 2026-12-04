-- The ML batch's input: one row per conversation, kept turns assembled in turn_index
-- order, so assembly stays testable in dbt instead of being re-derived in Python.
--
-- Reads the fact rather than int__feedback__unioned because the text must be REDACTED,
-- which only tfact_feedback carries. conversation_text is null until that asset lands.
-- Keep in step with EMPTY_CONVERSATION_PATTERN in dg_projects/ml/ml/lib/cluster.py.
{% set empty_text_pattern = "'\\[No content\\]|SCRUBBED|<[A-Z_]+>|-|\\s'" %}

with feedback as (
    select
        *
        , {{ regexp_replace_all("feedback_text", empty_text_pattern, "''") }} != ''
            as has_own_text
        , case
            when {{ regexp_replace_all("feedback_title", empty_text_pattern, "''") }} != ''
                then feedback_title
        end as subject_text
    from {{ ref('tfact_feedback') }}
)

, platform as (
    select
        platform_pk
        , platform_readable_id
    from {{ ref('dim_platform') }}
)

, feedback_source as (
    select
        feedback_source_pk
        , source_slug
    from {{ ref('dim_feedback_source') }}
)

select
    {{ dbt_utils.generate_surrogate_key(
        ["feedback_source.source_slug", "feedback.conversation_id"]
    ) }} as feedback_conversation_pk
    , feedback_source.source_slug
    , feedback.conversation_id as conversation_ref
    -- constant within a conversation: a ticket has one brand, a chat thread one agent
    , max(platform.platform_readable_id) as platform
    , min(feedback.feedback_occurred_at) as conversation_opened_at
    , count(*) as turn_count
    -- The ML assets store this with each summary and vector, so a turn a retired
    -- learner's deletion removed is caught even when a new reply keeps turn_count.
    , {{ array_join(
        "array_agg(feedback.feedback_pk order by feedback.feedback_pk nulls last)", ","
    ) }} as turn_pks
    , sum(feedback.feedback_text_chars) as conversation_text_chars
    , max(nullif(feedback.explicit_rating, '')) as explicit_rating
    -- nullif because array_join drops null elements: with the redaction stub in place
    -- every turn's text is null, and the join yields '' rather than null. An empty
    -- string reads as real content to the summarizer's skip rule.
    , case
        -- A Zendesk email sent with only a subject: the body arrives as "[No content]",
        -- so the subject stands in for it.
        when
            sum(case when feedback.has_own_text then 1 else 0 end) = 0
            and max(feedback.subject_text) is not null
            then max(feedback.subject_text)
        else nullif({{ array_join(
            "array_agg(feedback.feedback_text order by feedback.turn_index nulls last)",
            "\n---\n"
        ) }}, '')
    end as conversation_text
from feedback
inner join feedback_source
    on feedback.feedback_source_fk = feedback_source.feedback_source_pk
left join platform
    on feedback.platform_fk = platform.platform_pk
group by feedback_source.source_slug, feedback.conversation_id
