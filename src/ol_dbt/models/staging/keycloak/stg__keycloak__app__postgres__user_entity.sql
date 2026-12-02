-- Keycloak learner accounts

with source as (
    select * from {{ source('ol_warehouse_raw_data', 'raw__keycloak__app__postgres__user_entity') }}
)

{{ deduplicate_raw_table(raw_table='raw__keycloak__app__postgres__user_entity', partition_columns='id') }}

, cleaned as (
    select
        id as user_id
        , email as user_email
        , email_verified as user_is_email_verified
        , enabled as user_is_enabled
    from most_recent_source
    -- MITx Online and MIT Learn accounts log in through the olapps realm. The other realms
    -- hold none of the accounts dim_user.user_global_id points at.
    where realm_id = 'olapps'
)

select * from cleaned
