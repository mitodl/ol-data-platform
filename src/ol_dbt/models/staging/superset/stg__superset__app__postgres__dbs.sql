with source as (
    select * from {{ source('ol_warehouse_raw_data', 'raw__superset__app__postgres__dbs') }}
)

select
    id as database_id
    , database_name
    , uuid as database_uuid
    , expose_in_sqllab as database_is_exposed_in_sqllab
    , {{ cast_timestamp_to_iso8601('created_on') }} as database_created_on
    , {{ cast_timestamp_to_iso8601('changed_on') }} as database_updated_on
from source
