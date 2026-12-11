with superset_user as (
    select * from {{ ref('stg__superset__app__postgres__ab_user') }}
)

select
    {{ dbt_utils.generate_surrogate_key(['user_id']) }} as superset_user_pk
    , user_id as superset_user_id
    , user_username as superset_username
    , user_email as superset_user_email
    , user_first_name as superset_user_first_name
    , user_last_name as superset_user_last_name
    , user_is_active as superset_user_is_active
    , user_login_count as superset_user_login_count
    , user_last_login_on as superset_user_last_login_on
    , user_created_on as superset_user_created_on
from superset_user
