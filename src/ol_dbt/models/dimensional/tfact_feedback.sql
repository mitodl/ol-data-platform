{{ config(
    materialized='incremental',
    unique_key='feedback_pk',
    incremental_strategy='delete+insert',
    on_schema_change='append_new_columns',
    post_hook="delete from {{ this }}
    where feedback_pk not in (
        select {{ dbt_utils.generate_surrogate_key(['source_slug', 'source_record_ref']) }}
        from {{ ref('int__feedback__unioned') }}
    )
    and feedback_source_fk in (
        select distinct {{ dbt_utils.generate_surrogate_key(['source_slug']) }}
        from {{ ref('int__feedback__unioned') }}
    )"
) }}
-- The post_hook deletes turns no longer upstream, which would otherwise keep a
-- turn_index that a renumbered turn now holds. It skips a source with no rows upstream,
-- so a failed load cannot empty that source here.

with unioned as (
    select
        *
        , {{ json_query_string('source_metadata', "'$.courserun_platform'") }}
            as courserun_platform
    from {{ ref('int__feedback__unioned') }}
)

-- Zendesk tickets carry the email the learner wrote from, so they are matched on the
-- platform email. dim_user is unique on it; if that changes, this join fans out and
-- feedback_pk's unique test fails, which is the failure we want.
, dim_course_run as (
    select courserun_pk, courserun_readable_id, platform
    from {{ ref('dim_course_run') }}
    where is_current = true
)

, dim_course_content as (
    select content_block_pk, courserun_readable_id, block_id, platform
    from {{ ref('dim_course_content') }}
    where is_latest = true
)

, users_by_email as (
    select
        user_pk
        , lower(platform_email) as email
    from {{ ref('dim_user') }}
    where platform_email is not null
)

, users_by_global_id as (
    select user_pk, user_global_id
    from {{ ref('dim_user') }}
    where user_global_id is not null
)

{% set redacted = dev_schema_source('feedback_intermediate', 'feedback_redacted') %}

, redacted as (
{% if not redacted.is_unit_test and execute and not redacted.resolved_relation %}
    select
        cast(null as varchar) as source_slug
        , cast(null as varchar) as source_record_ref
        , cast(null as varchar) as title_redacted
        , cast(null as varchar) as text_redacted
    where false
{% else %}
    select * from {{ redacted.relation_ref }}
{% endif %}
)

{% if is_incremental() %}
, watermarks as (
    select feedback_source_fk, max(feedback_updated_at) as max_updated_at
    from {{ this }}
    group by feedback_source_fk
)
{% endif %}

select
    {{ dbt_utils.generate_surrogate_key(['unioned.source_slug', 'unioned.source_record_ref']) }}
        as feedback_pk
    , {{ dbt_utils.generate_surrogate_key(['unioned.source_slug']) }} as feedback_source_fk
    , {{ dbt_utils.generate_surrogate_key(['unioned.channel_slug']) }} as feedback_channel_fk
    -- subject_user_ref is a global id for MIT Learn sources and an email for Zendesk
    , coalesce(users_by_global_id.user_pk, users_by_email.user_pk) as user_fk
    , dim_course_run.courserun_pk as courserun_fk
    , dim_course_content.content_block_pk as content_block_fk
    -- the case keeps a null platform null; generate_surrogate_key would hash it
    , case
        when unioned.platform is not null
            then {{ dbt_utils.generate_surrogate_key(['unioned.platform']) }}
    end as platform_fk
    , cast(null as varchar) as organization_fk
    , {{ iso8601_to_date_key('unioned.occurred_at') }} as occurred_date_fk
    , {{ iso8601_to_time_key('unioned.occurred_at') }} as occurred_time_fk
    , {{ iso8601_to_date_key('unioned.created_at') }} as created_date_fk
    , {{ iso8601_to_time_key('unioned.created_at') }} as created_time_fk
    , {{ iso8601_to_date_key('unioned.updated_at') }} as updated_date_fk
    , {{ iso8601_to_time_key('unioned.updated_at') }} as updated_time_fk
    , unioned.conversation_ref as conversation_id
    , unioned.turn_index
    , unioned.is_conversation_opening
    , unioned.source_record_ref as source_record_id
    , unioned.source_url
    , unioned.subject_type
    , unioned.subject_ref
    , unioned.subject_url
    -- kept so user_fk can be re-resolved later without a rebuild
    , unioned.subject_user_ref
    , redacted.title_redacted as feedback_title
    , redacted.text_redacted as feedback_text
    , unioned.feedback_text_chars
    , unioned.explicit_rating
    , unioned.source_metadata
    , unioned.occurred_at as feedback_occurred_at
    , unioned.created_at as feedback_created_at
    , unioned.updated_at as feedback_updated_at
    , {{ cast_timestamp_to_iso8601('current_timestamp') }} as feedback_ingested_at
from unioned
left join users_by_global_id
    on unioned.subject_user_ref = users_by_global_id.user_global_id
left join users_by_email
    on lower(unioned.subject_user_ref) = users_by_email.email
left join dim_course_run
    on unioned.courserun_readable_id = dim_course_run.courserun_readable_id
    and unioned.courserun_platform = dim_course_run.platform
left join dim_course_content
    on unioned.block_id = dim_course_content.block_id
    and unioned.courserun_readable_id = dim_course_content.courserun_readable_id
    and unioned.courserun_platform = dim_course_content.platform
left join redacted
    on unioned.source_slug = redacted.source_slug
    and unioned.source_record_ref = redacted.source_record_ref
{% if is_incremental() %}
-- Joins, not correlated subqueries, for the checks below: those took minutes on Trino.
left join watermarks
    on watermarks.feedback_source_fk
        = {{ dbt_utils.generate_surrogate_key(['unioned.source_slug']) }}
left join {{ this }} as existing
    on existing.feedback_pk
        = {{ dbt_utils.generate_surrogate_key(['unioned.source_slug', 'unioned.source_record_ref']) }}
    -- Watermark on the CONVERSATION's updated_at, not the turn's: a ticket that gains a
    -- rating, a status change or a late-syncing comment re-enters with all of its turns,
    -- so delete+insert replaces them together. Filtering to unseen turns instead would
    -- freeze the ticket-level columns and leave turn_index inconsistent.
    --
    -- Per source, not a single global max: a global watermark would compare every
    -- source's rows against whichever source is currently newest, so a newly-added
    -- source's entire (older) history would never pass the filter. coalesce's fallback
    -- covers a source with no rows in the table yet, so its first run backfills
    -- everything instead of needing a manual --full-refresh.
    where unioned.updated_at > coalesce(watermarks.max_updated_at, '0001-01-01T00:00:00')
    -- Backfill: redaction landing or changing (a feedback_redacted full refresh under
    -- a new masking policy) does not bump the source ticket's updated_at, so the
    -- watermark alone would keep the old text forever. Reselect any row whose stored
    -- text or title differs from the current redaction, including the original
    -- null stub. A turn with no redaction row yet is left alone.
    or (
        existing.feedback_pk is not null
        and redacted.source_record_ref is not null
        and (
            {{ is_distinct_from('existing.feedback_text', 'redacted.text_redacted') }}
            or {{ is_distinct_from('existing.feedback_title', 'redacted.title_redacted') }}
        )
    )
    -- Re-key: a stored key that no longer matches the current resolution won't move
    -- updated_at to trigger the watermark. user_fk changes on a dim_user re-key;
    -- courserun_fk when a course run lands in dim_course_run after the turn;
    -- content_block_fk on a new course structure snapshot, since content_block_pk
    -- hashes retrieved_at; subject_type when a new agent is mapped. existing.feedback_pk
    -- is null for a turn not stored yet.
    or (
        existing.feedback_pk is not null
        and (
            {{ is_distinct_from(
                'existing.user_fk', 'coalesce(users_by_global_id.user_pk, users_by_email.user_pk)'
            ) }}
            or {{ is_distinct_from('existing.courserun_fk', 'dim_course_run.courserun_pk') }}
            or {{ is_distinct_from('existing.content_block_fk', 'dim_course_content.content_block_pk') }}
            or {{ is_distinct_from('existing.subject_type', 'unioned.subject_type') }}
        )
    )
    -- A turn not stored yet, or renumbered upstream: neither moves updated_at.
    or existing.feedback_pk is null
    or {{ is_distinct_from('existing.turn_index', 'unioned.turn_index') }}
{% endif %}
