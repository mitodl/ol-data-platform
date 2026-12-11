-- One row per thing a person did in production Superset that usage reporting counts.
-- These come from the events the browser logs (log_action = 'log'), which name the
-- dashboard and chart. The API rows logged for the same actions (ChartDataRestApi.data
-- and the like) are left out, since counting both would count one view twice. The API
-- rows kept, as api_export, are exports a script can make with no browser event: SQL
-- Lab's CSV export, and a chart-data request for CSV or Excel. The browser form-posts
-- its chart exports, and Superset logs no format for those, so they are never counted
-- here as well as from their browser event.
with logs as (
    select * from {{ ref('stg__superset__app__postgres__logs') }}
    where
        log_action = 'log'
        or log_action = 'SqlLabRestApi.export_csv'
        or log_action = 'ChartDataRestApi.data'
)

, classified as (
    select
        log_id
        , user_id
        , chart_id
        , log_created_on
        , log_event_source
        , log_result_format
        , dashboard_id
        , coalesce(log_event_name, log_action) as event_name
        , case
            when log_action = 'SqlLabRestApi.export_csv' then 'api_export'
            when log_action = 'ChartDataRestApi.data'
                then case when log_result_format in ('csv', 'xlsx') then 'api_export' end
            when log_event_name = 'mount_dashboard' then 'dashboard_view'
            when log_event_name = 'load_chart' then 'chart_view'
            when log_event_name = 'change_dashboard_filter' then 'filter_change'
            when log_event_name = 'mount_explorer' then 'explore_open'
            when log_event_name = 'sqllab_run_query' then 'sql_lab_query'
            -- Superset has renamed its download events across versions
            -- (chart_download_as_*, export_*_dashboard_chart, sqllab_download_csv), so
            -- a new name is counted rather than missed.
            when log_event_name like 'export%' or log_event_name like '%download%'
                then 'download'
        end as event_type
    from logs
)

, scoped as (
    select
        log_id
        , user_id
        , chart_id
        , log_created_on
        , event_name
        , event_type
        , log_result_format
        -- The browser sends events in batches, and Superset stamps the first event's
        -- dashboard on all of them, so an Explore event sent just after leaving a
        -- dashboard carries that dashboard. The event's own source says where it was.
        -- Older events record no source, so for those only the events that happen
        -- only on a dashboard keep it (mount_dashboard, change_dashboard_filter,
        -- export_*_dashboard_chart, dashboard_download_as_*).
        , case
            when log_event_source = 'dashboard' then dashboard_id
            when log_event_source is null and event_name like '%dashboard%'
                then dashboard_id
        end as dashboard_id
    from classified
    where event_type is not null
)

select
    {{ dbt_utils.generate_surrogate_key(['log_id']) }} as superset_event_pk
    , log_id
    , user_id as superset_user_id
    , dashboard_id
    , chart_id
    , case
        when user_id is not null
            then {{ dbt_utils.generate_surrogate_key(['user_id']) }}
    end as superset_user_fk
    , case
        when dashboard_id is not null
            then {{ dbt_utils.generate_surrogate_key(['dashboard_id']) }}
    end as superset_dashboard_fk
    , case
        when chart_id is not null
            then {{ dbt_utils.generate_surrogate_key(['chart_id']) }}
    end as superset_chart_fk
    , event_type
    , event_name
    , case
        when event_type not in ('download', 'api_export') then null
        when log_result_format is not null then log_result_format
        when event_name like '%csv%' then 'csv'
        when event_name like '%xls%' then 'xlsx'
        when event_name like '%pdf%' then 'pdf'
        when event_name like '%image%' then 'image'
        when event_name like '%json%' then 'json'
        else 'other'
    end as download_format
    , log_created_on as event_timestamp
    , {{ iso8601_to_date_key('log_created_on') }} as event_date_fk
from scoped
