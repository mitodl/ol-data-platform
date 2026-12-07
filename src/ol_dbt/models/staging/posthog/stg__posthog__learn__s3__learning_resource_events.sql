{#-
  Every MIT Learn PostHog event that names a learning resource, whatever the
  event is. The resource id is read the way MIT Learn's view-count ETL reads it
  (learning_resources/etl/posthog.py, posthog_transform_lrd_view_events): from
  `resource.id` when the event carries a `resource` object, otherwise from the
  `learning_resource_id` property. Events of every name are kept, with the name,
  so a consumer can count drawer views (`lrd_view`) or Learn's broader rule.

  Incremental on the raw table's dlt load id rather than event time, so older
  export hours loaded after newer ones are still read. A load id is stamped when
  extraction starts, not when the rows commit: a load package retried more than
  the 3-hour lookback after it started (e.g. a backfill chunk rerun the next
  day) is below the watermark. After a backfill, build this model once with
  --full-refresh.
-#}
{{ config(
    materialized="incremental",
    unique_key="resource_event_uuid",
    incremental_strategy="delete+insert",
    on_schema_change="append_new_columns",
    views_enabled=false
) }}

{%- set stored_load_id = none -%}
{%- if is_incremental() -%}
    {%- set stored_load_id = run_query(
        'select max(resource_event_load_id) from ' ~ this
    ).columns[0].values()[0] -%}
{%- endif %}

with source as (

    select
        uuid
        , event
        , timestamp
        , distinct_id
        , person_id
        , properties
        , _inserted_at
        , s3_object_key
        , _dlt_load_id
    from {{ source('ol_warehouse_raw_data', 'raw__posthog__learn__s3__events') }}
    -- Both property names contain "resource". The test reads the text once,
    -- where the JSON extraction below would parse every event's properties.
    where properties like '%resource%'
    {%- if stored_load_id is not none %}
        and _dlt_load_id >= '{{ dlt_load_id_floor(stored_load_id) }}'
    {%- endif %}

)

-- Extracted before deduplicating, so the window below sorts narrow rows rather
-- than every event's properties JSON.
, extracted as (

    select
        uuid as resource_event_uuid
        , event as resource_event_name
        , timestamp as resource_event_timestamp
        , distinct_id as resource_event_user_distinct_id
        , person_id as resource_event_user_person_id
        , nullif({{ json_query_string('properties', '\'$."$current_url"\'') }}, '')
            as resource_event_page_url
        , coalesce(
            {{ json_is_object(json_extract_json('properties', "'$.resource'")) }}, false
        ) as resource_event_has_resource_object
        , {{ json_query_string('properties', "'$.resource.id'") }} as resource_object_id
        , {{ json_query_string('properties', "'$.learning_resource_id'") }}
            as learning_resource_id_property
        , _dlt_load_id as resource_event_load_id
        , _inserted_at
        , s3_object_key
    from source

)

-- The raw table is at-least-once at hour granularity: a run that fails after
-- committing part of a load package re-reads those hours on the next attempt.
, extracted_deduped as (

    select
        *
        , row_number() over (
            partition by resource_event_uuid order by _inserted_at desc, s3_object_key desc
        ) as row_num
    from extracted

)

, resolved as (

    select
        *
        -- A `resource` object decides the id even when it has none, as in
        -- Learn: such an event names no resource.
        , {{ try_cast(
            "case when resource_event_has_resource_object then resource_object_id"
            ~ " else learning_resource_id_property end"
            , "bigint"
        ) }} as learning_resource_id
    from extracted_deduped
    where row_num = 1

)

select
    resource_event_uuid
    , resource_event_name
    , resource_event_timestamp
    , learning_resource_id
    , case
        when resource_event_has_resource_object then 'resource.id'
        else 'learning_resource_id'
    end as learning_resource_id_property_name
    , resource_event_name = 'lrd_view' as is_learning_resource_drawer_view
    , resource_event_user_distinct_id
    , resource_event_user_person_id
    , resource_event_page_url
    , resource_event_load_id
from resolved
where learning_resource_id > 0
