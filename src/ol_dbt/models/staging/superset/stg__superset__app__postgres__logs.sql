with source as (
    select * from {{ source('ol_warehouse_raw_data', 'raw__superset__app__postgres__logs') }}
)

select
    id as log_id
    , action as log_action
    , user_id
    , {{ json_extract_scalar(adapter.quote('json'), "'$.event_name'") }} as log_event_name
    , {{ json_extract_scalar(adapter.quote('json'), "'$.source'") }} as log_event_source
    -- A chart-data request's format: the format URL argument of
    -- GET /api/v1/chart/<pk>/data/, or result_format in a JSON request body.
    , lower(coalesce(
        {{ json_extract_scalar(adapter.quote('json'), "'$.format'") }}
        , {{ json_extract_scalar(adapter.quote('json'), "'$.result_format'") }}
    )) as log_result_format
    -- Superset logs 0 for "no dashboard" and "no chart" on some events (e.g. a chart
    -- loaded in Explore before it is saved).
    , nullif(dashboard_id, 0) as dashboard_id
    -- A chart downloaded from a dashboard names the chart only in the event's chartId,
    -- and GET /api/v1/chart/<pk>/data/ only as its pk. The loader lifts a chart-data
    -- request's form_data.slice_id to form_data_slice_id.
    , coalesce(
        nullif(slice_id, 0)
        , nullif({{ try_cast(json_extract_scalar(adapter.quote('json'), "'$.chartId'"), 'bigint') }}, 0)
        , nullif({{ try_cast(json_extract_scalar(adapter.quote('json'), "'$.form_data_slice_id'"), 'bigint') }}, 0)
        , case
            when {{ json_extract_scalar(adapter.quote('json'), "'$.object_ref'") }} = 'ChartDataRestApi.get_data'
                then nullif({{ try_cast(json_extract_scalar(adapter.quote('json'), "'$.pk'"), 'bigint') }}, 0)
        end
    ) as chart_id
    , {{ adapter.quote('json') }} as log_json
    , duration_ms as log_duration_ms
    , referrer as log_referrer_url
    , {{ cast_timestamp_to_iso8601('dttm') }} as log_created_on
from source
