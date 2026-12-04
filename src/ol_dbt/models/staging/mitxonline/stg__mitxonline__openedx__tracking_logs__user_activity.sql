-- MITx Online user activities from tracking logs
-- Due to size of the raw table, build this model as incremental and apply dedup on new rows
{{ config(
    materialized="incremental",
    unique_key=['user_username', 'useractivity_context_object', 'useractivity_event_source',
    'useractivity_event_type', 'useractivity_event_object', 'useractivity_timestamp'],
    incremental_strategy='delete+insert',
    on_schema_change='append_new_columns',
    views_enabled=false
) }}

{{ stg_openedx_tracking_logs_user_activity(
    'raw__mitxonline__openedx__tracking_log_events'
    , api_enrollments=true
) }}
