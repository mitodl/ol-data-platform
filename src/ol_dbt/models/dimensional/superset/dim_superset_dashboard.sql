with dashboards as (
    select * from {{ ref('stg__superset__app__postgres__dashboards') }}
)

select
    {{ dbt_utils.generate_surrogate_key(['dashboard_id']) }} as superset_dashboard_pk
    , dashboard_id
    , dashboard_title
    , dashboard_slug
    , dashboard_uuid
    , dashboard_is_published
    , dashboard_certified_by
    , dashboard_created_on
    , dashboard_updated_on
from dashboards
