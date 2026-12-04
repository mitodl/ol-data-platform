{{ config(
    materialized="incremental",
    unique_key=['user_username', 'useractivity_context_object', 'useractivity_event_source',
    'useractivity_event_type', 'useractivity_event_object', 'useractivity_timestamp'],
    incremental_strategy='delete+insert',
    on_schema_change='append_new_columns',
    views_enabled=false
) }}

{{ stg_openedx_tracking_logs_user_activity(
    'raw__mitx__openedx__tracking_log_events'
    , user_id_column='user_id'
    , event_type_from_name=true
) }}
