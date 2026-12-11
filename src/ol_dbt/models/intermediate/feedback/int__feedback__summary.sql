-- feedback_summaries' output, one row per conversation (its own upsert key is
-- feedback_conversation_pk) -- empty until the feedback_summaries asset has
-- materialized in this schema. conversation_summary/summary_model_version stay
-- null for a single-turn/short conversation regardless (the asset's own skip
-- rule, §A.1), and for one whose summary failed in a way the asset doesn't
-- retry (summary_failure names the error), not just when the table is missing.
{% set summary = dev_schema_source('feedback_intermediate', 'feedback_summaries') %}
{# summarized_at/prompt_version/summary_failure are newer columns -- a table
   upserted before they existed won't have them until the Dagster asset's own
   schema-evolution step next runs. #}
{% set summary_columns = adapter.get_columns_in_relation(summary.resolved_relation) | map(attribute='name') | list
    if summary.resolved_relation else [] %}
{% set summarized_at_exists = 'summarized_at' in summary_columns %}
{% set prompt_version_exists = 'prompt_version' in summary_columns %}
{% set summary_failure_exists = 'summary_failure' in summary_columns %}

{% if not summary.is_unit_test and execute and not summary.resolved_relation %}
select
    cast(null as varchar) as feedback_conversation_pk
    , cast(null as varchar) as conversation_summary
    , cast(null as varchar) as summary_model_version
    , cast(null as varchar) as prompt_version
    , cast(null as varchar) as summarized_at
    , cast(null as varchar) as summary_failure
where false
{% else %}
select
    feedback_conversation_pk
    , conversation_summary
    , summary_model_version
    , {{ 'prompt_version' if prompt_version_exists else 'cast(null as varchar)' }} as prompt_version
    -- This layer stores timestamps as ISO8601 varchar; summarized_at arrives as a
    -- native timestamp from Iceberg, so it needs converting, not a passthrough.
    , {{ cast_timestamp_to_iso8601('summarized_at') if summarized_at_exists else 'cast(null as varchar)' }} as summarized_at
    , {{ 'summary_failure' if summary_failure_exists else 'cast(null as varchar)' }} as summary_failure
from {{ summary.relation_ref }}
{% endif %}
