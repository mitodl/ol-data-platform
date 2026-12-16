{#-
  Rebuild from raw in event-date ranges with the tracking_log_reprocess_from /
  tracking_log_reprocess_before vars (macros/tracking_log_load_watermark.sql,
  and docs/STARROCKS_MIGRATION.md, "Rebuilding the largest models from raw").
  One query over all of raw spills to S3 on StarRocks and runs past
  insert_timeout.
-#}
-- MITx Online user activities from tracking logs
-- Due to size of the raw table, build this model as incremental and apply dedup on new rows
{{ config(
    materialized="incremental",
    unique_key=['user_username', 'useractivity_context_object', 'useractivity_event_source',
    'useractivity_event_type', 'useractivity_event_object', 'useractivity_timestamp'],
    incremental_strategy='delete+insert',
    on_schema_change='append_new_columns',
    views_enabled=false,
    incremental_predicates=tracking_log_reprocess_delete_predicates()
) }}

{{ stg_openedx_tracking_logs_user_activity(
    'raw__mitxonline__openedx__tracking_log_events'
    , api_enrollments=true
) }}
