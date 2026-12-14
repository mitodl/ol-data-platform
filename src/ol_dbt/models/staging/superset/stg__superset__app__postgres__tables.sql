with source as (
    select * from {{ source('ol_warehouse_raw_data', 'raw__superset__app__postgres__tables') }}
)

select
    id as dataset_id
    , table_name as dataset_table_name
    , {{ adapter.quote('schema') }} as dataset_schema
    , {{ adapter.quote('catalog') }} as dataset_catalog
    , database_id
    , description as dataset_description
    , is_sqllab_view as dataset_is_sqllab_view
    , uuid as dataset_uuid
    , created_by_fk as dataset_created_by_user_id
    , changed_by_fk as dataset_updated_by_user_id
    , {{ cast_timestamp_to_iso8601('created_on') }} as dataset_created_on
    , {{ cast_timestamp_to_iso8601('changed_on') }} as dataset_updated_on
from source
