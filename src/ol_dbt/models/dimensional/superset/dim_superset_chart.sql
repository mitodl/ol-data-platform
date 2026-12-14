with charts as (
    select * from {{ ref('stg__superset__app__postgres__slices') }}
)

, datasets as (
    select * from {{ ref('stg__superset__app__postgres__tables') }}
)

, connections as (
    select * from {{ ref('stg__superset__app__postgres__dbs') }}
)

select
    {{ dbt_utils.generate_surrogate_key(['charts.chart_id']) }} as superset_chart_pk
    , charts.chart_id
    , charts.chart_name
    , charts.chart_viz_type
    , charts.chart_uuid
    , charts.chart_certified_by
    , charts.dataset_id
    , datasets.dataset_table_name
    , datasets.dataset_schema
    , datasets.dataset_is_sqllab_view
    , connections.database_name
    , charts.chart_created_on
    , charts.chart_updated_on
from charts
left join datasets
    on charts.dataset_id = datasets.dataset_id
left join connections
    on datasets.database_id = connections.database_id
