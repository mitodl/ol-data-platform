{#-
  Rebuild from raw in event-date ranges with the tracking_log_reprocess_from /
  tracking_log_reprocess_before vars (macros/tracking_log_load_watermark.sql,
  and docs/STARROCKS_MIGRATION.md, "Rebuilding the largest models from raw").
  One query over all of raw spills to S3 on StarRocks and runs past
  insert_timeout.
-#}
{{ config(
    materialized="incremental",
    unique_key=['user_username', 'useractivity_context_object', 'useractivity_event_source',
    'useractivity_event_type', 'useractivity_event_object', 'useractivity_timestamp'],
    incremental_strategy='delete+insert',
    views_enabled=false,
    incremental_predicates=tracking_log_reprocess_delete_predicates()
) }}

with source as (
    select * from {{ source('ol_warehouse_raw_data','raw__edxorg__s3__tracking_logs') }}
    where
        username != ''
        and {{ json_query_string('context', "'$.user_id'") }} is not null
        {#- edX.org is not a QA branch of any model reading this (RFC 12711), and
            a first build exceeds QA StarRocks' batch resource group. -#}
        {{ exclude_from_lakes(['qa']) }}

        {% set reprocess_range = tracking_log_reprocess_range() %}
        {% if reprocess_range is not none %}
            and {{ reprocess_range }}
        {% elif is_incremental() %}
            and {{ adapter.quote('time') }} > (select max(this.useractivity_timestamp) from {{ this }} as this)
        {% endif %}
)

{# The table is frozen (ingestion/inventory/retired.yml), so no unit declares
   its metadata columns for the inventory to resolve. #}
{{ deduplicate_raw_table(
    order_by=['_airbyte_extracted_at', '_ab_source_file_last_modified']
    , partition_columns = 'username, context, event_source, event_type, event, ' ~ adapter.quote('time')
) }}
, cleaned as (
    select
        username as user_username
        , context as useractivity_context_object
        , event as useractivity_event_object
        , event_source as useractivity_event_source
        , page as useractivity_page_url
        , session as useractivity_session_id
        , ip as useractivity_ip
        , host as useractivity_http_host
        , agent as useractivity_http_user_agent
        , accept_language as useractivity_http_accept_language
        , referer as useractivity_http_referer
        , name as useractivity_event_name
        , event_type as useractivity_event_type
        , {{ extract_course_id_from_tracking_log(course_id_has_old_format=true) }} as courserun_readable_id
        , cast({{ json_query_string('context', "'$.user_id'") }} as integer) as user_id
        , {{ json_query_string('context', "'$.org_id'") }} as org_id
        , {{ json_query_string('context', "'$.path'") }} as useractivity_path
        --- use regex here to preserve the nanoseconds as date_parse truncates the fraction of second to milliseconds
        , {{ format_timestamp_as_iso8601(from_iso8601_timestamp_nanos(
            regexp_replace_with_backreferences(adapter.quote('time'), "'(\d{4}-\d{2}-\d{2})[ ](\d{2}:\d{2}:\d{2}\.\d+)(.*?)'", "'$1T$2$3'")
        ), fractional_digits=9) }} as useractivity_timestamp
    from most_recent_source
)

select * from cleaned
