with source as (
    select * from {{ source('ol_warehouse_raw_data', 'raw__superset__app__postgres__slices') }}
)

select
    id as chart_id
    , slice_name as chart_name
    , viz_type as chart_viz_type
    , datasource_type as chart_datasource_type
    , case when datasource_type = 'table' then datasource_id end as dataset_id
    , description as chart_description
    , uuid as chart_uuid
    , certified_by as chart_certified_by
    , created_by_fk as chart_created_by_user_id
    , changed_by_fk as chart_updated_by_user_id
    , last_saved_by_fk as chart_last_saved_by_user_id
    , {{ cast_timestamp_to_iso8601('created_on') }} as chart_created_on
    , {{ cast_timestamp_to_iso8601('changed_on') }} as chart_updated_on
    , {{ cast_timestamp_to_iso8601('last_saved_at') }} as chart_last_saved_on
from source
