-- An unexpired grant in user_courserun_access_grants whose hashed email matches no user on
-- any platform grants nothing in int__combined__user_courserun_access, with no other sign.
-- A row is a grant to fix (a mistyped hash, or an email the person has no account under),
-- so this fails at one row, not the default ten.
{{ config(error_if='>0') }}

with user_hashes as (
    select distinct {{ generate_hash_id('user_email') }} as hashed_user_email
    from {{ ref('int__combined__users') }}
    where user_email is not null
)

select
    grants.hashed_user_email
    , grants.platform
    , grants.scope_type
    , grants.scope_id
    , grants.owner
from {{ ref('user_courserun_access_grants') }} as grants
left join user_hashes
    on grants.hashed_user_email = user_hashes.hashed_user_email
where
    (grants.expires_on is null or grants.expires_on >= current_date)
    and user_hashes.hashed_user_email is null
