with events as (
    select * from {{ ref('tfact_superset_event') }}
)

, superset_user as (
    select * from {{ ref('dim_superset_user') }}
)

, dashboards as (
    select * from {{ ref('dim_superset_dashboard') }}
)

, charts as (
    select * from {{ ref('dim_superset_chart') }}
)

, date_dim as (
    select * from {{ ref('dim_date') }}
)

, daily as (
    select
        superset_user_id
        , dashboard_id
        , chart_id
        , superset_user_fk
        , superset_dashboard_fk
        , superset_chart_fk
        , event_date_fk
        , count_if(event_type = 'dashboard_view') as dashboard_views
        , count_if(event_type = 'chart_view') as chart_views
        , count_if(event_type = 'filter_change') as filter_changes
        , count_if(event_type = 'explore_open') as explore_opens
        , count_if(event_type = 'sql_lab_query') as sql_lab_queries
        , count_if(event_type = 'download') as downloads
        , count_if(event_type = 'api_export') as api_exports
        , count_if(event_type = 'download' and download_format = 'csv') as csv_downloads
        , count_if(event_type = 'download' and download_format = 'xlsx') as xlsx_downloads
    from events
    group by
        superset_user_id
        , dashboard_id
        , chart_id
        , superset_user_fk
        , superset_dashboard_fk
        , superset_chart_fk
        , event_date_fk
)

select
    date_dim.date as usage_date
    , daily.superset_user_id
    , superset_user.superset_username
    , daily.dashboard_id
    , dashboards.dashboard_title
    , daily.chart_id
    , charts.chart_name
    , charts.chart_viz_type
    , charts.dataset_schema
    , charts.dataset_table_name
    , charts.database_name
    , daily.dashboard_views
    , daily.chart_views
    , daily.filter_changes
    , daily.explore_opens
    , daily.sql_lab_queries
    , daily.downloads
    , daily.api_exports
    , daily.csv_downloads
    , daily.xlsx_downloads
from daily
inner join date_dim
    on daily.event_date_fk = date_dim.date_key
left join superset_user
    on daily.superset_user_fk = superset_user.superset_user_pk
left join dashboards
    on daily.superset_dashboard_fk = dashboards.superset_dashboard_pk
left join charts
    on daily.superset_chart_fk = charts.superset_chart_pk
