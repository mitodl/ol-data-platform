---MITx users from MITx Online and edX with dedup
---For users exist on both MITx Online and edX.org, profile data are COALESCE from MITx Online, MicroMasters or edX.org

with users as (
    select * from {{ ref('int__mitxonline__users') }}
)
----deduplicate users based on their openedx user_username, prioritizing those with an openedx_user_id
-- and the most recent joined date

, mitxonline_users as (
    select * from (
        select
            *
            , row_number() over (
                partition by user_username
                order by openedx_user_id asc nulls last, user_joined_on desc
            ) as row_num
        from users
    ) as ranked_users
    where row_num = 1
)

, edxorg_users as (
    select * from {{ ref('int__edxorg__mitx_users') }}
)

, micromasters_users as (
    select * from {{ ref('int__micromasters__users') }}
)

, mitxonline_users_view as (
    select
        mitxonline_users.user_id as user_mitxonline_id
        , mitxonline_users.user_global_id
        , mitxonline_users.user_username as user_mitxonline_username
        , mitxonline_users.user_edxorg_username
        , mitxonline_users.user_email as user_mitxonline_email
        , micromasters_users.user_email as user_micromasters_email
        , micromasters_users.user_id as user_micromasters_id
        , mitxonline_users.user_full_name
        , mitxonline_users.user_first_name
        , mitxonline_users.user_last_name
        , mitxonline_users.user_joined_on
        , mitxonline_users.user_last_login
        , mitxonline_users.user_is_active
        , true as is_mitxonline_user
        , coalesce(mitxonline_users.user_company, micromasters_users.user_company_name) as user_company
        , coalesce(mitxonline_users.user_industry, micromasters_users.user_company_industry) as user_industry
        , coalesce(mitxonline_users.user_job_title, micromasters_users.user_job_position) as user_job_title
        , coalesce(
            nullif(mitxonline_users.user_address_country, ''), nullif(micromasters_users.user_address_country, '')
        ) as user_address_country
        , coalesce(
            nullif(mitxonline_users.user_address_state, '')
            , nullif(micromasters_users.user_address_state_or_territory, '')
        ) as user_address_state
        , coalesce(
            mitxonline_users.user_highest_education, micromasters_users.user_highest_education
        ) as user_highest_education
        , coalesce(mitxonline_users.user_gender, micromasters_users.user_gender) as user_gender
        , coalesce(
            mitxonline_users.user_birth_year, cast(substring(micromasters_users.user_birth_date, 1, 4) as int)
        ) as user_birth_year
    from mitxonline_users
    left join micromasters_users on mitxonline_users.user_username = micromasters_users.user_mitxonline_username
)

---augment edxorg users profile with MicroMasters
, edxorg_users_view as (
    select
        edxorg_users.user_id as user_edxorg_id
        , edxorg_users.user_username as user_edxorg_username
        , edxorg_users.user_email as user_edxorg_email
        , micromasters_users.user_email as user_micromasters_email
        , micromasters_users.user_id as user_micromasters_id
        , micromasters_users.user_first_name
        , micromasters_users.user_last_name
        , edxorg_users.user_joined_on
        , edxorg_users.user_last_login
        , edxorg_users.user_is_active
        , micromasters_users.user_company_name
        , micromasters_users.user_company_industry
        , micromasters_users.user_job_position
        , micromasters_users.user_address_state_or_territory
        , micromasters_users.user_address_postal_code
        , micromasters_users.user_street_address
        , micromasters_users.user_address_city
        , true as is_edxorg_user
        , coalesce(
            nullif(micromasters_users.user_full_name, ''), nullif(edxorg_users.user_full_name, '')
        ) as user_full_name
        , coalesce(
            nullif(micromasters_users.user_address_country, ''), nullif(edxorg_users.user_country, '')
        ) as user_address_country
        , coalesce(
            micromasters_users.user_highest_education, edxorg_users.user_highest_education
        ) as user_highest_education
        , coalesce(micromasters_users.user_gender, edxorg_users.user_gender) as user_gender
        , coalesce(
            cast(substring(micromasters_users.user_birth_date, 1, 4) as int), edxorg_users.user_birth_year
        ) as user_birth_year
    from edxorg_users
    left join micromasters_users on edxorg_users.user_username = micromasters_users.user_edxorg_username
)

---Primary link: the edX.org username on the MITx Online side. Sourced only from
-- MicroMasters social auth, so populated for a minority of users.
, username_links as (
    select
        mitxonline_users_view.user_mitxonline_id
        , edxorg_users_view.user_edxorg_id
    from mitxonline_users_view
    inner join edxorg_users_view
        on mitxonline_users_view.user_edxorg_username = edxorg_users_view.user_edxorg_username
)

, unlinked_mitxonline as (
    select mitxonline_users_view.*
    from mitxonline_users_view
    left join username_links
        on mitxonline_users_view.user_mitxonline_id = username_links.user_mitxonline_id
    where username_links.user_mitxonline_id is null
        and mitxonline_users_view.user_mitxonline_email is not null
)

, unlinked_edxorg as (
    select edxorg_users_view.*
    from edxorg_users_view
    left join username_links on edxorg_users_view.user_edxorg_id = username_links.user_edxorg_id
    where username_links.user_edxorg_id is null
        and edxorg_users_view.user_edxorg_email is not null
)

---Fallback link on email, for users the username link cannot reach. A few addresses are
-- shared by two accounts, so rank both directions and keep only mutual first choices:
-- that caps the match at one account per side, which the unique tests depend on.
, email_link_candidates as (
    select
        unlinked_mitxonline.user_mitxonline_id
        , unlinked_edxorg.user_edxorg_id
        , row_number() over (
            partition by unlinked_mitxonline.user_mitxonline_id
            order by
                unlinked_edxorg.user_last_login desc nulls last
                , unlinked_edxorg.user_joined_on desc nulls last
                , unlinked_edxorg.user_edxorg_id asc nulls last
        ) as edxorg_rank
        , row_number() over (
            partition by unlinked_edxorg.user_edxorg_id
            order by
                unlinked_mitxonline.user_last_login desc nulls last
                , unlinked_mitxonline.user_joined_on desc nulls last
                , unlinked_mitxonline.user_mitxonline_id asc nulls last
        ) as mitxonline_rank
    from unlinked_mitxonline
    inner join unlinked_edxorg
        on lower(unlinked_mitxonline.user_mitxonline_email) = lower(unlinked_edxorg.user_edxorg_email)
)

, email_links as (
    select
        user_mitxonline_id
        , user_edxorg_id
    from email_link_candidates
    where edxorg_rank = 1 and mitxonline_rank = 1
)

, account_links as (
    select * from username_links
    union all
    select * from email_links
)

, mitxonline_micromasters_holders as (
    select
        mitxonline_users_view.user_mitxonline_id
        , coalesce(
            mitxonline_users_view.user_micromasters_id, edxorg_users_view.user_micromasters_id
        ) as user_micromasters_id
    from mitxonline_users_view
    left join account_links on mitxonline_users_view.user_mitxonline_id = account_links.user_mitxonline_id
    left join edxorg_users_view on account_links.user_edxorg_id = edxorg_users_view.user_edxorg_id
)

---MicroMasters to MITx Online on email, for MicroMasters accounts whose mitxonline social auth
-- doesn't resolve. The MITx Online account has to hold no MicroMasters id yet. Mutual first
-- choices, as in email_links, because some MicroMasters accounts share an address.
, unlinked_micromasters as (
    select micromasters_users.*
    from micromasters_users
    left join mitxonline_users_view on micromasters_users.user_id = mitxonline_users_view.user_micromasters_id
    where mitxonline_users_view.user_micromasters_id is null
        and micromasters_users.user_email is not null
)

, mitxonline_without_micromasters as (
    select mitxonline_users_view.*
    from mitxonline_users_view
    inner join mitxonline_micromasters_holders
        on mitxonline_users_view.user_mitxonline_id = mitxonline_micromasters_holders.user_mitxonline_id
    where mitxonline_micromasters_holders.user_micromasters_id is null
        and mitxonline_users_view.user_mitxonline_email is not null
)

, micromasters_email_link_candidates as (
    select
        mitxonline_without_micromasters.user_mitxonline_id
        , unlinked_micromasters.user_id as user_micromasters_id
        , row_number() over (
            partition by mitxonline_without_micromasters.user_mitxonline_id
            order by
                unlinked_micromasters.user_last_login desc nulls last
                , unlinked_micromasters.user_joined_on desc nulls last
                , unlinked_micromasters.user_id asc nulls last
        ) as micromasters_rank
        , row_number() over (
            partition by unlinked_micromasters.user_id
            order by
                mitxonline_without_micromasters.user_last_login desc nulls last
                , mitxonline_without_micromasters.user_joined_on desc nulls last
                , mitxonline_without_micromasters.user_mitxonline_id asc nulls last
        ) as mitxonline_rank
    from mitxonline_without_micromasters
    inner join unlinked_micromasters
        on lower(mitxonline_without_micromasters.user_mitxonline_email) = lower(unlinked_micromasters.user_email)
)

, micromasters_email_links as (
    select
        user_mitxonline_id
        , user_micromasters_id
    from micromasters_email_link_candidates
    where micromasters_rank = 1 and mitxonline_rank = 1
)

, mitxonline_edxorg_users as (
    select
        mitxonline_users_view.user_mitxonline_id
        , edxorg_users_view.user_edxorg_id
        , mitxonline_users_view.user_global_id
        , mitxonline_users_view.user_mitxonline_username
        -- Keeps the username the MicroMasters-only row held for edX.org accounts with no row of
        -- their own. One that has a row keeps it there: dim_user readers join edX.org events on
        -- this username, so repeating it would fan them out.
        , coalesce(
            edxorg_users_view.user_edxorg_username
            , case when email_linked_edxorg.user_edxorg_id is null then email_linked_micromasters.user_edxorg_username end
        ) as user_edxorg_username
        , mitxonline_users_view.user_mitxonline_email
        , edxorg_users_view.user_edxorg_email
        , mitxonline_users_view.user_joined_on as user_joined_on_mitxonline
        , edxorg_users_view.user_joined_on as user_joined_on_edxorg
        , mitxonline_users_view.user_last_login as user_last_login_on_mitxonline
        , edxorg_users_view.user_last_login as user_last_login_on_edxorg
        , mitxonline_users_view.user_is_active as user_is_active_on_mitxonline
        , edxorg_users_view.user_is_active as user_is_active_on_edxorg
        , coalesce(
            email_linked_micromasters.user_address_postal_code, edxorg_users_view.user_address_postal_code
        ) as user_address_postal_code
        , coalesce(email_linked_micromasters.user_street_address, edxorg_users_view.user_street_address)
            as user_street_address
        , coalesce(email_linked_micromasters.user_address_city, edxorg_users_view.user_address_city)
            as user_address_city
        , coalesce(mitxonline_users_view.is_mitxonline_user is not null, false) as is_mitxonline_user
        , edxorg_users_view.is_edxorg_user is not null
            or (email_linked_edxorg.user_edxorg_id is null and email_linked_micromasters.user_edxorg_username is not null)
            as is_edxorg_user
        -- nullif because the MITx Online legaladdress and name fields store blanks, not
        -- nulls, and a blank would win the coalesce and mask a populated edX.org value.
        , coalesce(
            nullif(mitxonline_users_view.user_full_name, '')
            , nullif(email_linked_micromasters.user_full_name, '')
            , nullif(edxorg_users_view.user_full_name, '')
        ) as user_full_name
        , coalesce(
            nullif(mitxonline_users_view.user_first_name, '')
            , nullif(email_linked_micromasters.user_first_name, '')
            , nullif(edxorg_users_view.user_first_name, '')
        ) as user_first_name
        , coalesce(
            nullif(mitxonline_users_view.user_last_name, '')
            , nullif(email_linked_micromasters.user_last_name, '')
            , nullif(edxorg_users_view.user_last_name, '')
        ) as user_last_name
        , coalesce(
            nullif(mitxonline_users_view.user_address_country, '')
            , nullif(email_linked_micromasters.user_address_country, '')
            , nullif(edxorg_users_view.user_address_country, '')
        ) as user_address_country
        , coalesce(
            nullif(mitxonline_users_view.user_address_state, '')
            , nullif(email_linked_micromasters.user_address_state_or_territory, '')
            , nullif(edxorg_users_view.user_address_state_or_territory, '')
        ) as user_address_state
        , coalesce(
            mitxonline_users_view.user_highest_education
            , email_linked_micromasters.user_highest_education
            , edxorg_users_view.user_highest_education
        ) as user_highest_education
        , coalesce(
            mitxonline_users_view.user_gender, email_linked_micromasters.user_gender, edxorg_users_view.user_gender
        ) as user_gender
        , coalesce(
            mitxonline_users_view.user_birth_year
            , cast(substring(email_linked_micromasters.user_birth_date, 1, 4) as int)
            , edxorg_users_view.user_birth_year
        ) as user_birth_year
        , coalesce(
            mitxonline_users_view.user_company
            , email_linked_micromasters.user_company_name
            , edxorg_users_view.user_company_name
        ) as user_company
        , coalesce(
            mitxonline_users_view.user_job_title
            , email_linked_micromasters.user_job_position
            , edxorg_users_view.user_job_position
        ) as user_job_title
        , coalesce(
            mitxonline_users_view.user_industry
            , email_linked_micromasters.user_company_industry
            , edxorg_users_view.user_company_industry
        ) as user_industry
        , coalesce(
            mitxonline_users_view.user_micromasters_id
            , email_linked_micromasters.user_id
            , case when moved_micromasters.user_micromasters_id is null then edxorg_users_view.user_micromasters_id end
        ) as user_micromasters_id
        , coalesce(
            mitxonline_users_view.user_micromasters_email
            , email_linked_micromasters.user_email
            , case when moved_micromasters.user_micromasters_id is null then edxorg_users_view.user_micromasters_email end
        ) as user_micromasters_email
        , email_linked_micromasters.user_id is not null as is_micromasters_linked_by_email
        , email_linked_edxorg.user_edxorg_id as user_micromasters_edxorg_id
        , email_linked_micromasters.user_edxorg_username as user_micromasters_edxorg_username
    from mitxonline_users_view
    left join account_links on mitxonline_users_view.user_mitxonline_id = account_links.user_mitxonline_id
    full outer join edxorg_users_view on account_links.user_edxorg_id = edxorg_users_view.user_edxorg_id
    left join micromasters_email_links
        on mitxonline_users_view.user_mitxonline_id = micromasters_email_links.user_mitxonline_id
    left join micromasters_users as email_linked_micromasters
        on micromasters_email_links.user_micromasters_id = email_linked_micromasters.user_id
    left join edxorg_users_view as email_linked_edxorg
        on micromasters_email_links.user_micromasters_id = email_linked_edxorg.user_micromasters_id
    -- The id belongs on the account with the MicroMasters email (hq#14166), so the edX.org row
    -- that reached it through social auth gives it up.
    left join micromasters_email_links as moved_micromasters
        on edxorg_users_view.user_micromasters_id = moved_micromasters.user_micromasters_id
)

select
    is_mitxonline_user
    , is_edxorg_user
    , user_global_id
    , user_mitxonline_id
    , user_edxorg_id
    , user_micromasters_id
    , user_mitxonline_username
    , user_edxorg_username
    , user_mitxonline_email
    , user_edxorg_email
    , user_micromasters_email
    , user_joined_on_mitxonline
    , user_joined_on_edxorg
    , user_last_login_on_mitxonline
    , user_last_login_on_edxorg
    , user_is_active_on_mitxonline
    , user_is_active_on_edxorg
    , user_full_name
    , user_first_name
    , user_last_name
    , user_address_country
    , user_address_state
    , user_address_city
    , user_address_postal_code
    , user_street_address
    , user_highest_education
    , user_gender
    , user_birth_year
    , user_company
    , user_industry
    , user_job_title
    , is_micromasters_linked_by_email
    , user_micromasters_edxorg_id
    , user_micromasters_edxorg_username
    , case
        when is_mitxonline_user = true
            then {{ generate_hash_id(dbt.concat(["cast(user_mitxonline_id as varchar)", "'MITx Online'"])) }}
        when is_edxorg_user = true
            then {{ generate_hash_id(dbt.concat(["cast(user_edxorg_id as varchar)", "'edX.org'"])) }}
    end as user_hashed_id
from mitxonline_edxorg_users

union distinct
--- append micromasters users who don't exist in mitxonline_edxorg_users
select
    if(micromasters_users.user_mitxonline_username is not null, true, false) as is_mitxonline_user
    , if(micromasters_users.user_edxorg_username is not null, true, false) as is_edxorg_user
    , null as user_global_id
    , null as user_mitxonline_id
    , null as user_edxorg_id
    , micromasters_users.user_id as user_micromasters_id
    , micromasters_users.user_mitxonline_username
    , micromasters_users.user_edxorg_username
    , null as user_mitxonline_email
    , null as user_edxorg_email
    , micromasters_users.user_email as user_micromasters_email
    , null as user_joined_on_mitxonline
    , null as user_joined_on_edxorg
    , null as user_last_login_on_mitxonline
    , null as user_last_login_on_edxorg
    , null as user_is_active_on_mitxonline
    , null as user_is_active_on_edxorg
    , micromasters_users.user_full_name
    , micromasters_users.user_first_name
    , micromasters_users.user_last_name
    , micromasters_users.user_address_country
    , micromasters_users.user_address_state_or_territory as user_address_state
    , micromasters_users.user_address_city
    , micromasters_users.user_address_postal_code
    , micromasters_users.user_street_address
    , micromasters_users.user_highest_education
    , micromasters_users.user_gender
    , cast(substring(micromasters_users.user_birth_date, 1, 4) as int) as user_birth_year
    , micromasters_users.user_company_name as user_company
    , micromasters_users.user_company_industry as user_industry
    , micromasters_users.user_job_position as user_job_title
    , false as is_micromasters_linked_by_email
    , null as user_micromasters_edxorg_id
    , null as user_micromasters_edxorg_username
    , {{ generate_hash_id(dbt.concat(["cast(user_micromasters_id as varchar)", "'MicroMasters'"])) }} as user_hashed_id
-- A person can hold two MicroMasters accounts, one reached from the edX.org side and one
-- from MITx Online, but a collapsed row above keeps only one user_micromasters_id (MITx
-- Online wins the coalesce). The other account is appended here and legitimately repeats
-- the collapsed row's edX.org username, so user_edxorg_username is unique only per
-- MicroMasters account -- see the compound test in _int_mitx__models.yml.
from micromasters_users
left join mitxonline_edxorg_users
    on micromasters_users.user_id = mitxonline_edxorg_users.user_micromasters_id
where mitxonline_edxorg_users.user_micromasters_id is null
