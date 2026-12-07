with edx_certificate as (
    select
        *
        ,  {{ format_course_id('courserun_readable_id', false) }} as courseware_id
    from {{ ref('int__edxorg__mitx_courserun_certificates') }}
    where user_email not like 'retired__user%' and user_username not like 'retired__user%'
)

--- one name per email. A small number of MicroMasters emails appear on two rows
--- with differing names, which would otherwise duplicate a user_email downstream.
, micromasters_user_full_name as (
    select
        user_email
        , user_full_name
    from (
        select
            lower(user_email) as user_email
            , nullif(trim(user_full_name), '') as user_full_name
            , row_number() over (
                partition by lower(user_email) order by user_joined_on desc nulls last
            ) as _row_num
        from {{ ref('int__micromasters__users') }}
        where user_email is not null and nullif(trim(user_full_name), '') is not null
    ) as ranked_micromasters_users
    where _row_num = 1
)

, program_entitlements as (
    select distinct
        user_email
        , user_id as user_edxorg_id
        , nullif(trim(user_full_name), '') as user_full_name
    from {{ ref('stg__edxorg__program_entitlement') }}
    where user_email is not null
        and user_email not like 'retired__user%'
        --- expired entitlements don't need an MITx Online account created
        and (
            expiration_date is null
            or expiration_date
            >= date '{{ var("edxorg_migration_entitlement_expiration_cutoff") }}'
        )
)

, retired_users as (
    select user_id
    from {{ ref('int__edxorg__mitx_users') }}
    where
        user_is_active = false
)

, mitx_user as (
    select * from {{ ref('int__mitx__users') }}
)

, edx_certificate_user as (
   select
        edx_certificate.*
        , mitx_user.user_gender
        , mitx_user.user_birth_year
        , mitx_user.user_address_country
        , row_number() over (
              partition by edx_certificate.user_email order by mitx_user.user_joined_on_edxorg desc
        ) as certificate_user_rank
    from edx_certificate
    inner join mitx_user on edx_certificate.user_email = mitx_user.user_edxorg_email
)

, cert_users as (
    select distinct
        lower(edx_certificate_user.user_email) as user_email
        , coalesce(
            mitx_user1.user_mitxonline_id
            , mitx_user2.user_mitxonline_id
        ) as user_mitxonline_id
        , nullif(trim(edx_certificate_user.user_full_name), '') as user_full_name
        , edx_certificate_user.user_gender
        , edx_certificate_user.user_birth_year
        , edx_certificate_user.user_address_country as user_country
    from edx_certificate_user
    left join mitx_user as mitx_user1 on edx_certificate_user.user_mitxonline_username = mitx_user1.user_mitxonline_username
    left join mitx_user as mitx_user2 on lower(edx_certificate_user.user_email) = lower(mitx_user2.user_mitxonline_email)
    left join retired_users on edx_certificate_user.user_id = retired_users.user_id
    where
        edx_certificate_user.certificate_user_rank = 1
        and retired_users.user_id is null
)

, entitlement_users as (
    select distinct
        lower(program_entitlements.user_email) as user_email
        , coalesce(
            mitx_user.user_mitxonline_id
            , mitx_user2.user_mitxonline_id
        ) as user_mitxonline_id
        , coalesce(
            nullif(trim(mitx_user.user_full_name), '')
            , program_entitlements.user_full_name
        ) as user_full_name
        , mitx_user.user_gender
        , mitx_user.user_birth_year
        , mitx_user.user_address_country as user_country
    from program_entitlements
    left join mitx_user
         on program_entitlements.user_edxorg_id = mitx_user.user_edxorg_id
    left join mitx_user as mitx_user2
        on lower(program_entitlements.user_email) = lower(mitx_user2.user_mitxonline_email)
)

, cert_entitlement_users as (
    select
        coalesce(cert_users.user_email, entitlement_users.user_email) as user_email
        , coalesce(cert_users.user_mitxonline_id, entitlement_users.user_mitxonline_id) as user_mitxonline_id
        , coalesce(cert_users.user_full_name, entitlement_users.user_full_name) as user_full_name
        , coalesce(cert_users.user_gender, entitlement_users.user_gender) as user_gender
        , coalesce(cert_users.user_birth_year, entitlement_users.user_birth_year) as user_birth_year
        , coalesce(cert_users.user_country, entitlement_users.user_country) as user_country
    from cert_users
    full outer join entitlement_users
        on cert_users.user_email = entitlement_users.user_email
)

, future_enrollment_users as (
    select distinct
        lower(user_email) as user_email
        , user_mitxonline_id
        , nullif(trim(user_full_name), '') as user_full_name
        , user_gender
        , user_birth_year
        , user_country
    from {{ ref('edxorg_to_mitxonline_enrollments') }}
    where courseruncertificate_created_on is null
)

, migration_users as (
    select * from cert_entitlement_users

    union all

    select * from future_enrollment_users
    where not exists (
        select 1 from cert_entitlement_users
        where cert_entitlement_users.user_email = future_enrollment_users.user_email
    )
)

--- the username and email joins on mitx_user can match more than one MITx Online
--- account, so collapse to one row per email, preferring a migrated account
, deduplicated_users as (
    select
        *
        , row_number() over (
            partition by user_email order by user_mitxonline_id asc nulls last
        ) as _row_num
    from migration_users
)

select
    deduplicated_users.user_email
    , deduplicated_users.user_mitxonline_id
    , coalesce(
        deduplicated_users.user_full_name
        , micromasters_user_full_name.user_full_name
    ) as user_full_name
    , deduplicated_users.user_gender
    , deduplicated_users.user_birth_year
    , deduplicated_users.user_country as user_address_country
from deduplicated_users
left join micromasters_user_full_name
    on deduplicated_users.user_email = micromasters_user_full_name.user_email
where deduplicated_users._row_num = 1
