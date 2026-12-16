with source as (
    select * from {{ source('ol_warehouse_raw_data', 'raw__superset__app__postgres__ab_user') }}
)

select
    id as user_id
    , username as user_username
    , email as user_email
    , first_name as user_first_name
    , last_name as user_last_name
    , active as user_is_active
    , login_count as user_login_count
    , {{ cast_timestamp_to_iso8601('last_login') }} as user_last_login_on
    , {{ cast_timestamp_to_iso8601('created_on') }} as user_created_on
from source
