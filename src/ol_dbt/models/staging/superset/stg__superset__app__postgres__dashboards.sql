with source as (
    select * from {{ source('ol_warehouse_raw_data', 'raw__superset__app__postgres__dashboards') }}
)

select
    id as dashboard_id
    , dashboard_title
    , slug as dashboard_slug
    , published as dashboard_is_published
    , description as dashboard_description
    , uuid as dashboard_uuid
    , certified_by as dashboard_certified_by
    , created_by_fk as dashboard_created_by_user_id
    , changed_by_fk as dashboard_updated_by_user_id
    , {{ cast_timestamp_to_iso8601('created_on') }} as dashboard_created_on
    , {{ cast_timestamp_to_iso8601('changed_on') }} as dashboard_updated_on
from source
