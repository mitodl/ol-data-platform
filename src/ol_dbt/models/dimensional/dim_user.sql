-- MITx users from MITx Online and edX with dedup
-- For users exist on both MITx Online and edX.org
with mitx_users as (
    select
        user_mitxonline_id as mitxonline_application_user_id
        , user_mitxonline_username
        , user_global_id
        , user_edxorg_id as edxorg_openedx_user_id
        , user_edxorg_username
        , user_mitxonline_email
        , user_edxorg_email
        , user_full_name as full_name
        , user_address_country as address_country
        , user_highest_education as highest_education
        , user_gender as gender
        , user_birth_year as birth_year
        , user_company as company
        , user_job_title as job_title
        , user_industry as industry
        , user_address_state
        , user_street_address
        , user_address_city
        , user_address_postal_code
        , user_is_active_on_mitxonline
        , user_is_active_on_edxorg
        , user_joined_on_mitxonline
        , user_joined_on_edxorg
        , case
            when user_is_active_on_mitxonline and user_joined_on_mitxonline > user_joined_on_edxorg
                then user_mitxonline_email
            else coalesce(user_edxorg_email, user_mitxonline_email, user_micromasters_email)
        end as user_email
        , user_micromasters_id
    from {{ ref('int__mitx__users') }}
)

, mitlearn_openedx_users as (
    select
        openedx_user_id
        , user_username
        , user_email
    from {{ ref('stg__mitxonline__openedx__mysql__auth_user') }}
)

, mitxonline_app_openedxuser_mapping as (
    select * from {{ ref('stg__mitxonline__app__postgres__openedx_openedxuser') }}
)

-- The MITx Online account's own username and name, as int__mitxonline__users resolves them:
-- the Open edX username when the account links to an Open edX user that exists, else the
-- application username. Joined on the account id the row publishes, so both come from the
-- same account.
, mitxonline_account_view as (
    select
        user_id
        , user_username
        , nullif(trim(user_full_name), '') as user_full_name
    from {{ ref('int__mitxonline__users') }}
)

-- MITx Pro Users
, mitxpro_users as (
    select
        user_id
        , user_username
        , user_email
        , user_full_name
        , user_is_active
        , user_joined_on
    from {{ ref('stg__mitxpro__app__postgres__users_user') }}
)

, mitxpro_legaladdress as (
    select
        user_id
        , user_address_country
        , user_address_state_or_territory
        , user_street_address
        , user_address_city
        , user_address_postal_code
    from {{ ref('stg__mitxpro__app__postgres__users_legaladdress') }}
)

, mitxpro_profile as (
    select
        user_id
        , user_highest_education
        , user_gender
        , user_birth_year
        , user_company
        , user_job_title
        , user_industry
    from {{ ref('stg__mitxpro__app__postgres__users_profile') }}
)

, mitxpro_openedx_users as (
    select
        openedx_user_id
        , user_username
        , user_email
    from {{ ref('stg__mitxpro__openedx__mysql__auth_user') }}
)

, mitxpro_user_view as (
    select
        mitxpro_users.user_username
        , mitxpro_users.user_email
        , mitxpro_users.user_full_name
        , mitxpro_legaladdress.user_address_country
        , mitxpro_legaladdress.user_address_state_or_territory
        , mitxpro_legaladdress.user_street_address
        , mitxpro_legaladdress.user_address_city
        , mitxpro_legaladdress.user_address_postal_code
        , mitxpro_profile.user_highest_education
        , mitxpro_profile.user_gender
        , mitxpro_profile.user_birth_year
        , mitxpro_profile.user_company
        , mitxpro_profile.user_job_title
        , mitxpro_profile.user_industry
        , 'mitxpro' as platform
        , mitxpro_users.user_id
        , mitxpro_users.user_is_active
        , mitxpro_users.user_joined_on
    from mitxpro_users
    left join mitxpro_legaladdress on mitxpro_users.user_id = mitxpro_legaladdress.user_id
    left join mitxpro_profile on mitxpro_users.user_id = mitxpro_profile.user_id
)

, emeritus_users as (
    select * from (
        select
            user_id
            , user_email
            , user_full_name
            , user_address_country
            , user_gender
            , user_company
            , user_job_title
            , user_industry
            , user_address_street
            , user_address_city
            , user_address_postal_code
            -- Enrollment rows often tie on both dates. The trailing columns make the pick
            -- deterministic, and must stay in step with int__combined__users.
            , row_number() over (
                partition by coalesce(user_id, user_email, user_full_name)
                order by
                    user_gdpr_consent_date desc
                    , enrollment_created_on desc
                    , enrollment_updated_on desc
                    , user_id asc nulls last
                    , user_email asc nulls last
                    , user_full_name asc nulls last
                    , user_address_country asc nulls last
                    , user_gender asc nulls last
                    , user_company asc nulls last
                    , user_job_title asc nulls last
                    , user_industry asc nulls last
                    , user_address_street asc nulls last
                    , user_address_city asc nulls last
                    , user_address_state asc nulls last
                    , user_address_postal_code asc nulls last
            ) as row_num
        from {{ ref('stg__emeritus__api__bigquery__user_enrollments') }}
    ) as subquery
    where row_num = 1
)

, global_alumni_users as (
    select * from (
        select
            user_id
            , user_email
            , user_full_name
            , user_address_country
            , user_gender
            , user_company
            , user_job_title
            , user_industry
            , user_address_street
            , user_address_city
            , user_address_postal_code
            -- Same deterministic tie-break as emeritus_users.
            , row_number() over (
                partition by user_email
                order by
                    user_gdpr_consent_date desc
                    , courserun_start_on desc
                    , user_id asc nulls last
                    , user_email asc nulls last
                    , user_full_name asc nulls last
                    , user_address_country asc nulls last
                    , user_gender asc nulls last
                    , user_company asc nulls last
                    , user_job_title asc nulls last
                    , user_industry asc nulls last
                    , user_address_street asc nulls last
                    , user_address_city asc nulls last
                    , user_address_state asc nulls last
                    , user_address_postal_code asc nulls last
            ) as row_num
        from {{ ref('stg__global_alumni__api__bigquery__user_enrollments') }}
    ) as subquery
    where row_num = 1
)

-- Residential Users
, mitxresidential_openedx_users as (
    select
        user_username
        , user_email
        , user_full_name
        , user_is_active
        , user_id
        , user_joined_on
    from {{ ref('stg__mitxresidential__openedx__auth_user') }}
)

, mitxresidential_profile as (
    select
        user_address_country
        , user_highest_education
        , user_gender
        , user_birth_year
        , user_address_city
        , user_id
    from {{ ref('stg__mitxresidential__openedx__auth_userprofile') }}
)

, mitxresidential_user_view as (
    select
        mitxresidential_openedx_users.user_username
        , mitxresidential_openedx_users.user_email
        , mitxresidential_openedx_users.user_full_name
        , mitxresidential_profile.user_address_country
        , mitxresidential_profile.user_highest_education
        , mitxresidential_profile.user_gender
        , mitxresidential_profile.user_birth_year
        , mitxresidential_profile.user_address_city
        , 'residential' as platform
        , mitxresidential_openedx_users.user_id
        , mitxresidential_openedx_users.user_is_active
        , mitxresidential_openedx_users.user_joined_on
    from mitxresidential_openedx_users
    left join mitxresidential_profile on mitxresidential_openedx_users.user_id = mitxresidential_profile.user_id
)

, bootcamps_user_view as (
    select * from {{ ref('int__bootcamps__users') }}
)

, mitx_users_view as (
    select
        mitx_users.user_global_id
        , mitlearn_openedx_users.openedx_user_id as mitlearn_openedx_user_id
        , mitlearn_openedx_users.openedx_user_id as mitxonline_openedx_user_id
        , mitx_users.mitxonline_application_user_id
        , coalesce(
            mitxonline_app_openedxuser_mapping.openedxuser_username
            , mitx_users.user_mitxonline_username
            , mitlearn_openedx_users.user_username
        ) as user_mitxonline_username
        , mitx_users.edxorg_openedx_user_id
        , mitx_users.user_edxorg_username
        , coalesce(mitx_users.user_email, mitlearn_openedx_users.user_email) as email
        , mitx_users.full_name
        , mitx_users.address_country
        , mitx_users.highest_education
        , mitx_users.gender
        , mitx_users.birth_year
        , mitx_users.company
        , mitx_users.job_title
        , mitx_users.industry
        , mitx_users.user_address_state
        , mitx_users.user_street_address
        , mitx_users.user_address_city
        , mitx_users.user_address_postal_code
        , mitx_users.user_is_active_on_mitxonline
        , mitx_users.user_joined_on_mitxonline
        , mitx_users.user_is_active_on_edxorg
        , mitx_users.user_joined_on_edxorg
        , mitx_users.user_micromasters_id
    from mitx_users
    left join mitxonline_app_openedxuser_mapping
        on mitx_users.mitxonline_application_user_id = mitxonline_app_openedxuser_mapping.user_id
    full outer join mitlearn_openedx_users
        on mitxonline_app_openedxuser_mapping.openedxuser_username = mitlearn_openedx_users.user_username
)

, learn_user_deduped_by_email as (
    select * from (
        select
            *
            , row_number() over (
                partition by user_email
                order by user_created_on desc
            ) as row_num
        from {{ ref('stg__mitlearn__app__postgres__users_user') }}
    ) as subquery
    where row_num = 1
)

-- Learn can hold two accounts per user_global_id, which fans out the join to MITx below.
-- nulls last: Trino sorts nulls largest, ranking never-logged-in accounts first.
, learn_user as (
    select * from (
        select
            *
            , row_number() over (
                partition by user_global_id, case when user_global_id is null then user_id end
                order by user_last_login desc nulls last, user_created_on desc nulls last, user_id desc
            ) as global_id_row_num
        from learn_user_deduped_by_email
    ) as subquery
    where global_id_row_num = 1
)

, learn_profile as (
    select * from {{ ref('stg__mitlearn__app__postgres__profiles_profile') }}
)

, learn_user_topic_interests as (
    select
        profile_topic_interests.profile_id
        -- Sorted so the array is the same on every build.
        , array_agg(topic.learningresourcetopic_name order by topic.learningresourcetopic_name nulls last) as topic_interests
    from {{ ref('stg__mitlearn__app__postgres__profiles_profile_topic_interests') }} as profile_topic_interests
    join {{ ref('stg__mitlearn__app__postgres__learning_resources_learningresourcetopic') }} as topic
        on profile_topic_interests.learningresourcetopic_id = topic.learningresourcetopic_id
    group by profile_topic_interests.profile_id

)

-- Some Learn profile names are a Python dict repr, {'givenName': 'A', 'familyName': 'B'},
-- where a missing part is None. Only a name that starts like that dict is parsed, so a display
-- name like {Gaurav} Gaming is kept. A part that is None or not quoted extracts as null.
{% set learn_dict_name = "'^[ ]*[{][''\"]givenName[''\"]: '" %}
{% set learn_dict_given_name = "'[''\"]givenName[''\"]: [''\"](.*?)[''\"], [''\"]familyName[''\"]'" %}
{% set learn_dict_family_name = "'[''\"]familyName[''\"]: [''\"](.*)[''\"][}]$'" %}

, learn_user_view as(
    select
        learn_user.user_global_id
        , learn_user.user_id as mitlearn_user_id
        , learn_user.user_email as email
        -- A blank name is null, not ' ', so the coalesce with the MITx name below can fall through.
        , coalesce(
            nullif(trim(
                case
                    when {{ regexp_like('learn_profile.user_name', learn_dict_name) }}
                    then concat(
                        coalesce({{ regexp_extract_or_null('learn_profile.user_name', learn_dict_given_name, 1) }}, '')
                        , ' '
                        , coalesce({{ regexp_extract_or_null('learn_profile.user_name', learn_dict_family_name, 1) }}, '')
                    )
                    else learn_profile.user_name
                end
            ), '')
            , nullif(trim(concat(coalesce(learn_user.user_first_name, ''), ' ', coalesce(learn_user.user_last_name, ''))), '')
        ) as full_name
        , nullif(trim(learn_profile.user_current_education), '') as highest_education
        , learn_user.user_is_active as user_is_active_on_mitlearn
        , learn_user.user_joined_on as user_joined_on_mitlearn
    from learn_user
    left join learn_profile on learn_user.user_id = learn_profile.user_id
)

, users_with_global_id as (
    select
        learn_user_view.mitlearn_user_id
        , mitx_users_view.mitlearn_openedx_user_id
        , mitx_users_view.mitxonline_openedx_user_id
        , mitx_users_view.mitxonline_application_user_id
        , mitx_users_view.user_mitxonline_username
        , mitx_users_view.edxorg_openedx_user_id
        , mitx_users_view.user_edxorg_username
        , mitx_users_view.address_country
        , mitx_users_view.gender
        , mitx_users_view.birth_year
        , mitx_users_view.company
        , mitx_users_view.job_title
        , mitx_users_view.industry
        , mitx_users_view.user_address_state
        , mitx_users_view.user_street_address
        , mitx_users_view.user_address_city
        , mitx_users_view.user_address_postal_code
        , learn_user_view.user_is_active_on_mitlearn
        , learn_user_view.user_joined_on_mitlearn
        , mitx_users_view.user_is_active_on_mitxonline
        , mitx_users_view.user_joined_on_mitxonline
        , mitx_users_view.user_is_active_on_edxorg
        , mitx_users_view.user_joined_on_edxorg
        , coalesce(learn_user_view.full_name, mitx_users_view.full_name) as full_name
        , coalesce(learn_user_view.user_global_id, mitx_users_view.user_global_id) as user_global_id
        , coalesce(learn_user_view.highest_education, mitx_users_view.highest_education) as highest_education
        , coalesce(
            case
                when mitx_users_view.user_is_active_on_mitxonline
                    and mitx_users_view.user_joined_on_mitxonline > learn_user_view.user_joined_on_mitlearn
                then mitx_users_view.email
            end,
            learn_user_view.email,
            mitx_users_view.email
        ) as email
        , mitx_users_view.user_micromasters_id
    from mitx_users_view
             full outer join learn_user_view on mitx_users_view.user_global_id = learn_user_view.user_global_id
)

-- id_source is an id namespace, not a platform: the same integer means different people
-- in mitxonline's application and open edX id spaces.
, combined_accounts as (
    select
        case
            when mitlearn_user_id is not null then 'mitlearn'
            when mitxonline_application_user_id is not null then 'mitxonline'
            when edxorg_openedx_user_id is not null then 'edxorg'
            when user_micromasters_id is not null then 'micromasters'
            when mitxonline_openedx_user_id is not null then 'mitxonline_openedx'
        end as id_source
        , coalesce(
            cast(mitlearn_user_id as varchar)
            , cast(mitxonline_application_user_id as varchar)
            , cast(edxorg_openedx_user_id as varchar)
            , cast(user_micromasters_id as varchar)
            , cast(mitxonline_openedx_user_id as varchar)
        ) as id_source_user_id
        , user_global_id
        , mitlearn_user_id
        , mitlearn_openedx_user_id
        , mitxonline_openedx_user_id
        , mitxonline_application_user_id
        , user_mitxonline_username
        , null as mitxpro_openedx_user_id
        , null as mitxpro_application_user_id
        , null as user_mitxpro_username
        , null as residential_openedx_user_id
        , null as user_residential_username
        , null as user_bootcamps_username
        , edxorg_openedx_user_id
        , user_edxorg_username
        , null as emeritus_user_id
        , null as global_alumni_user_id
        , null as emeritus_identity_key
        , null as global_alumni_identity_key
        , lower(email) as email
        , full_name
        , address_country
        , highest_education
        , gender
        , birth_year
        , company
        , job_title
        , industry
        , user_address_state as address_state
        , user_street_address
        , user_address_city
        , user_address_postal_code
        , user_is_active_on_mitlearn
        , user_joined_on_mitlearn
        , user_is_active_on_mitxonline
        , user_joined_on_mitxonline
        , user_is_active_on_edxorg
        , user_joined_on_edxorg
        , null as user_is_active_on_mitxpro
        , null as user_joined_on_mitxpro
        , null as user_is_active_on_residential
        , null as user_joined_on_residential
        , user_micromasters_id as micromasters_user_id
        , null as bootcamps_application_user_id
        , null as user_is_active_on_bootcamps
        , null as user_joined_on_bootcamps
    from users_with_global_id
    where email is not null

    union all

    select
        'mitxpro' as id_source
        , cast(mitxpro_user_view.user_id as varchar) as id_source_user_id
        , null as user_global_id
        , null as mitlearn_user_id
        , null as mitlearn_openedx_user_id
        , null as mitxonline_openedx_user_id
        , null as mitxonline_application_user_id
        , null as user_mitxonline_username
        , coalesce(
            openedx_users_username.openedx_user_id, openedx_users_email.openedx_user_id
        ) as mitxpro_openedx_user_id
        , mitxpro_user_view.user_id as mitxpro_application_user_id
        , mitxpro_user_view.user_username as user_mitxpro_username
        , null as residential_openedx_user_id
        , null as user_residential_username
        , null as user_bootcamps_username
        , null as edxorg_openedx_user_id
        , null as user_edxorg_username
        , null as emeritus_user_id
        , null as global_alumni_user_id
        , null as emeritus_identity_key
        , null as global_alumni_identity_key
        , lower(mitxpro_user_view.user_email) as email
        , mitxpro_user_view.user_full_name as full_name
        , mitxpro_user_view.user_address_country as address_country
        , mitxpro_user_view.user_highest_education as highest_education
        , mitxpro_user_view.user_gender as gender
        , mitxpro_user_view.user_birth_year as birth_year
        , mitxpro_user_view.user_company as company
        , mitxpro_user_view.user_job_title as job_title
        , mitxpro_user_view.user_industry as industry
        , mitxpro_user_view.user_address_state_or_territory as address_state
        , mitxpro_user_view.user_street_address
        , mitxpro_user_view.user_address_city
        , mitxpro_user_view.user_address_postal_code
        , null as user_is_active_on_mitlearn
        , null as user_joined_on_mitlearn
        , null as user_is_active_on_mitxonline
        , null as user_joined_on_mitxonline
        , null as user_is_active_on_edxorg
        , null as user_joined_on_edxorg
        , mitxpro_user_view.user_is_active as user_is_active_on_mitxpro
        , mitxpro_user_view.user_joined_on as user_joined_on_mitxpro
        , null as user_is_active_on_residential
        , null as user_joined_on_residential
        , null as micromasters_user_id
        , null as bootcamps_application_user_id
        , null as user_is_active_on_bootcamps
        , null as user_joined_on_bootcamps
    from mitxpro_user_view
    left join mitxpro_openedx_users as openedx_users_username
        on mitxpro_user_view.user_username = openedx_users_username.user_username
    left join mitxpro_openedx_users as openedx_users_email
        on lower(mitxpro_user_view.user_email) = lower(openedx_users_email.user_email)
    where mitxpro_user_view.user_email is not null

    union all

    select
        'emeritus' as id_source
        -- null where Emeritus has no user_id: these accounts get keyed off the email below
        , cast(user_id as varchar) as id_source_user_id
        , null as user_global_id
        , null as mitlearn_user_id
        , null as mitlearn_openedx_user_id
        , null as mitxonline_openedx_user_id
        , null as mitxonline_application_user_id
        , null as user_mitxonline_username
        , null as mitxpro_openedx_user_id
        , null as mitxpro_application_user_id
        , null as user_mitxpro_username
        , null as residential_openedx_user_id
        , null as user_residential_username
        , null as user_bootcamps_username
        , null as edxorg_openedx_user_id
        , null as user_edxorg_username
        , user_id as emeritus_user_id
        , null as global_alumni_user_id
        -- The Emeritus id, or the email for learners Emeritus sent without one. Raw email, not
        -- lower(), so it matches the user_hashed_id downstream marts compute. No full_name
        -- fallback: rows without an email are filtered out below.
        , coalesce(user_id, user_email) as emeritus_identity_key
        , null as global_alumni_identity_key
        , lower(user_email) as email
        , user_full_name as full_name
        , user_address_country as address_country
        , null as highest_education
        , user_gender as gender
        , null as birth_year
        , user_company as company
        , user_job_title as job_title
        , user_industry as industry
        , null as address_state
        , user_address_street as user_street_address
        , user_address_city
        , user_address_postal_code
        , null as user_is_active_on_mitlearn
        , null as user_joined_on_mitlearn
        , null as user_is_active_on_mitxonline
        , null as user_joined_on_mitxonline
        , null as user_is_active_on_edxorg
        , null as user_joined_on_edxorg
        , null as user_is_active_on_mitxpro
        , null as user_joined_on_mitxpro
        , null as user_is_active_on_residential
        , null as user_joined_on_residential
        , null as micromasters_user_id
        , null as bootcamps_application_user_id
        , null as user_is_active_on_bootcamps
        , null as user_joined_on_bootcamps
    from emeritus_users
    where user_email is not null

    union all

    select
        'global_alumni' as id_source
        , cast(user_id as varchar) as id_source_user_id
        , null as user_global_id
        , null as mitlearn_user_id
        , null as mitlearn_openedx_user_id
        , null as mitxonline_openedx_user_id
        , null as mitxonline_application_user_id
        , null as user_mitxonline_username
        , null as mitxpro_openedx_user_id
        , null as mitxpro_application_user_id
        , null as user_mitxpro_username
        , null as residential_openedx_user_id
        , null as user_residential_username
        , null as user_bootcamps_username
        , null as edxorg_openedx_user_id
        , null as user_edxorg_username
        , null as emeritus_user_id
        , user_id as global_alumni_user_id
        , null as emeritus_identity_key
        -- Email-first, unlike Emeritus: a Global Alumni student_id is not unique per person.
        , coalesce(user_email, user_id) as global_alumni_identity_key
        , lower(user_email) as email
        , user_full_name as full_name
        , user_address_country as address_country
        , null as highest_education
        , user_gender as gender
        , null as birth_year
        , user_company as company
        , user_job_title as job_title
        , user_industry as industry
        , null as address_state
        , user_address_street as user_street_address
        , user_address_city
        , user_address_postal_code
        , null as user_is_active_on_mitlearn
        , null as user_joined_on_mitlearn
        , null as user_is_active_on_mitxonline
        , null as user_joined_on_mitxonline
        , null as user_is_active_on_edxorg
        , null as user_joined_on_edxorg
        , null as user_is_active_on_mitxpro
        , null as user_joined_on_mitxpro
        , null as user_is_active_on_residential
        , null as user_joined_on_residential
        , null as micromasters_user_id
        , null as bootcamps_application_user_id
        , null as user_is_active_on_bootcamps
        , null as user_joined_on_bootcamps
    from global_alumni_users
    where user_email is not null

    union all

    select
        'residential' as id_source
        , cast(mitxresidential_user_view.user_id as varchar) as id_source_user_id
        , null as user_global_id
        , null as mitlearn_user_id
        , null as mitlearn_openedx_user_id
        , null as mitxonline_openedx_user_id
        , null as mitxonline_application_user_id
        , null as user_mitxonline_username
        , null as mitxpro_openedx_user_id
        , null as mitxpro_application_user_id
        , null as user_mitxpro_username
        , mitxresidential_user_view.user_id as residential_openedx_user_id
        , mitxresidential_user_view.user_username as user_residential_username
        , null as user_bootcamps_username
        , null as edxorg_openedx_user_id
        , null as user_edxorg_username
        , null as emeritus_user_id
        , null as global_alumni_user_id
        , null as emeritus_identity_key
        , null as global_alumni_identity_key
        , lower(mitxresidential_user_view.user_email) as email
        , mitxresidential_user_view.user_full_name as full_name
        , mitxresidential_user_view.user_address_country as address_country
        , mitxresidential_user_view.user_highest_education as highest_education
        , mitxresidential_user_view.user_gender as gender
        , mitxresidential_user_view.user_birth_year as birth_year
        , null as company
        , null as job_title
        , null as industry
        , null as address_state
        , null as user_street_address
        , mitxresidential_user_view.user_address_city
        , null as user_address_postal_code
        , null as user_is_active_on_mitlearn
        , null as user_joined_on_mitlearn
        , null as user_is_active_on_mitxonline
        , null as user_joined_on_mitxonline
        , null as user_is_active_on_edxorg
        , null as user_joined_on_edxorg
        , null as user_is_active_on_mitxpro
        , null as user_joined_on_mitxpro
        , mitxresidential_user_view.user_is_active as user_is_active_on_residential
        , mitxresidential_user_view.user_joined_on as user_joined_on_residential
        , null as micromasters_user_id
        , null as bootcamps_application_user_id
        , null as user_is_active_on_bootcamps
        , null as user_joined_on_bootcamps
    from mitxresidential_user_view
    where mitxresidential_user_view.user_email is not null

    union all

    select
        'bootcamps' as id_source
        , cast(bootcamps_user_view.user_id as varchar) as id_source_user_id
        , null as user_global_id
        , null as mitlearn_user_id
        , null as mitlearn_openedx_user_id
        , null as mitxonline_openedx_user_id
        , null as mitxonline_application_user_id
        , null as user_mitxonline_username
        , null as mitxpro_openedx_user_id
        , null as mitxpro_application_user_id
        , null as user_mitxpro_username
        , null as residential_openedx_user_id
        , null as user_residential_username
        , bootcamps_user_view.user_username as user_bootcamps_username
        , null as edxorg_openedx_user_id
        , null as user_edxorg_username
        , null as emeritus_user_id
        , null as global_alumni_user_id
        , null as emeritus_identity_key
        , null as global_alumni_identity_key
        , lower(bootcamps_user_view.user_email) as email
        , bootcamps_user_view.user_full_name as full_name
        , bootcamps_user_view.user_address_country as address_country
        , bootcamps_user_view.user_highest_education as highest_education
        , bootcamps_user_view.user_gender as gender
        , bootcamps_user_view.user_birth_year as birth_year
        , bootcamps_user_view.user_company as company
        , bootcamps_user_view.user_job_title as job_title
        , bootcamps_user_view.user_industry as industry
        , bootcamps_user_view.user_address_state_or_territory as address_state
        , bootcamps_user_view.user_street_address
        , bootcamps_user_view.user_address_city
        , bootcamps_user_view.user_address_postal_code
        , null as user_is_active_on_mitlearn
        , null as user_joined_on_mitlearn
        , null as user_is_active_on_mitxonline
        , null as user_joined_on_mitxonline
        , null as user_is_active_on_edxorg
        , null as user_joined_on_edxorg
        , null as user_is_active_on_mitxpro
        , null as user_joined_on_mitxpro
        , null as user_is_active_on_residential
        , null as user_joined_on_residential
        , null as micromasters_user_id
        , bootcamps_user_view.user_id as bootcamps_application_user_id
        , bootcamps_user_view.user_is_active as user_is_active_on_bootcamps
        , bootcamps_user_view.user_joined_on as user_joined_on_bootcamps
    from bootcamps_user_view
    where bootcamps_user_view.user_email is not null

)

-- Shared email still groups accounts into one person: for MITx Pro, Bootcamps, Residential,
-- Emeritus and Global Alumni it is the only signal we have. But the key is named after one
-- account in the group - global id first, else the highest-ranked id source - so a user
-- editing their email no longer re-keys them.
-- Ranked so the key lands on the same account whose id agg_view's max() surfaces below.
, ranked_accounts as (
    select
        -- Outranks id_source_rank: an id-less emeritus row (9) must still lose to an
        -- id-bearing global_alumni row (10).
        case when combined_accounts.id_source_user_id is null then 1 else 0 end as has_no_source_id
        , case
            when combined_accounts.user_global_id is not null then 0
            when combined_accounts.id_source = 'mitlearn' then 1
            when combined_accounts.id_source = 'mitxonline' then 2
            when combined_accounts.id_source = 'edxorg' then 3
            when combined_accounts.id_source = 'micromasters' then 4
            when combined_accounts.id_source = 'mitxonline_openedx' then 5
            when combined_accounts.id_source = 'mitxpro' then 6
            when combined_accounts.id_source = 'residential' then 7
            when combined_accounts.id_source = 'bootcamps' then 8
            when combined_accounts.id_source = 'emeritus' then 9
            when combined_accounts.id_source = 'global_alumni' then 10
        end as id_source_rank
        -- Emeritus and Global Alumni ids are varchar, and agg_view surfaces them with a
        -- lexicographic max(). Nulling sort_id falls the ordering through to the
        -- lexicographic key below so the key names the account agg_view's ids come from.
        , case
            when combined_accounts.id_source in ('emeritus', 'global_alumni') then null
            else {{ try_cast('combined_accounts.id_source_user_id', 'bigint') }}
        end as sort_id
        , combined_accounts.*
    from combined_accounts
)

-- The two windows below must stay identical. They're written out rather than shared through a
-- named WINDOW clause, which StarRocks doesn't support.
, account_identity as (
    select
        first_value(case
            when ranked_accounts.user_global_id is not null then 'global'
            when ranked_accounts.id_source_user_id is not null then ranked_accounts.id_source
            else 'email'
        end) over (
            partition by ranked_accounts.email
            order by
                ranked_accounts.has_no_source_id asc nulls last
                , ranked_accounts.id_source_rank asc nulls last
                , ranked_accounts.user_global_id desc
                , ranked_accounts.sort_id desc nulls last
                , ranked_accounts.id_source_user_id desc
        ) as user_identity_source
        , first_value(coalesce(ranked_accounts.user_global_id, ranked_accounts.id_source_user_id, ranked_accounts.email))
            over (
                partition by ranked_accounts.email
                order by
                    ranked_accounts.has_no_source_id asc nulls last
                    , ranked_accounts.id_source_rank asc nulls last
                    , ranked_accounts.user_global_id desc
                    , ranked_accounts.sort_id desc nulls last
                    , ranked_accounts.id_source_user_id desc
            ) as user_identity_id
        , ranked_accounts.*
    from ranked_accounts
)

, combined_users as (
    select
        {{ dbt_utils.generate_surrogate_key([
            'account_identity.user_identity_source',
            'account_identity.user_identity_id'
        ]) }} as user_pk
        , account_identity.*
    from account_identity
)

-- The base row is the one whose latest join date is newest. Each row nulls the join dates
-- of platforms it isn't from and Trino's greatest() is null-propagating, so every argument
-- is coalesced to '' first - these are ISO8601 strings, so '' sorts below any real date.
, ranked_users as (
    select
        *
        , row_number() over (
            partition by user_pk
            order by
                greatest(
                    coalesce(user_joined_on_mitlearn, '')
                    , coalesce(user_joined_on_mitxonline, '')
                    , coalesce(user_joined_on_edxorg, '')
                    , coalesce(user_joined_on_mitxpro, '')
                    , coalesce(user_joined_on_residential, '')
                    , coalesce(user_joined_on_bootcamps, '')
                ) desc
                , id_source asc nulls last
                , id_source_user_id asc nulls last
                -- Accounts with no join dates (Emeritus, Global Alumni) can still tie here, e.g.
                -- one student id sent under two emails. Ordering by every column the base row
                -- supplies makes row_num unique wherever the output could differ.
                , email asc nulls last
                , full_name asc nulls last
                , address_country asc nulls last
                , highest_education asc nulls last
                , gender asc nulls last
                , birth_year asc nulls last
                , company asc nulls last
                , job_title asc nulls last
                , industry asc nulls last
                , address_state asc nulls last
                , mitlearn_user_id asc nulls last
                -- Last, so tied rows that differ only in address still pick the same one on every build.
                , user_street_address asc nulls last
                , user_address_city asc nulls last
                , user_address_postal_code asc nulls last
        ) as row_num
        , coalesce(
            nullif(trim(user_street_address), '')
            , nullif(trim(user_address_city), '')
            , nullif(trim(user_address_postal_code), '')
        ) is not null as has_street_address
    from combined_users
)

, base_info as (
    select *
    from ranked_users
    where row_num = 1
)

-- Most recent flexible pricing (financial aid) application per MITxOnline user.
-- Sparse: only populated for users who have submitted an income-based aid application.
, latest_income as (
    select
        user_id
        , flexiblepriceapplication_income_usd as latest_income_usd
        , flexiblepriceapplication_original_income as latest_original_income
        , flexiblepriceapplication_original_currency as latest_original_currency
    from (
        select
            user_id
            , flexiblepriceapplication_income_usd
            , flexiblepriceapplication_original_income
            , flexiblepriceapplication_original_currency
            , row_number() over (
                partition by user_id
                order by flexiblepriceapplication_updated_on desc, flexiblepriceapplication_id desc
            ) as rn
        from {{ ref('int__mitxonline__flexiblepricing_flexiblepriceapplication') }}
    ) as ranked
    where rn = 1
)

, agg_view as (
    select
        user_pk
        , max(user_global_id) as user_global_id
        , max(mitlearn_user_id) as mitlearn_user_id
        , max(mitlearn_openedx_user_id) as mitlearn_openedx_user_id
        , max(mitxonline_openedx_user_id) as mitxonline_openedx_user_id
        , max(mitxonline_application_user_id) as mitxonline_application_user_id
        , max(user_mitxonline_username) as user_mitxonline_username
        , max(mitxpro_openedx_user_id) as mitxpro_openedx_user_id
        , max(mitxpro_application_user_id) as mitxpro_application_user_id
        , max(user_mitxpro_username) as user_mitxpro_username
        , max(residential_openedx_user_id) as residential_openedx_user_id
        , max(user_residential_username) as user_residential_username
        , max(user_bootcamps_username) as user_bootcamps_username
        , max(edxorg_openedx_user_id) as edxorg_openedx_user_id
        , max(emeritus_user_id) as emeritus_user_id
        , max(global_alumni_user_id) as global_alumni_user_id
        -- Prefer the person's Emeritus id; fall back to the email only when none of their
        -- Emeritus rows has one.
        , coalesce(max(emeritus_user_id), max(emeritus_identity_key)) as emeritus_identity_key
        , max(global_alumni_identity_key) as global_alumni_identity_key
        , max(micromasters_user_id) as micromasters_user_id
        , max(user_edxorg_username) as user_edxorg_username
        , max(user_is_active_on_mitlearn) as user_is_active_on_mitlearn
        , max(user_joined_on_mitlearn) as user_joined_on_mitlearn
        , max(user_is_active_on_mitxonline) as user_is_active_on_mitxonline
        , max(user_joined_on_mitxonline) as user_joined_on_mitxonline
        , max(user_is_active_on_edxorg) as user_is_active_on_edxorg
        , max(user_joined_on_edxorg) as user_joined_on_edxorg
        , max(user_is_active_on_mitxpro) as user_is_active_on_mitxpro
        , max(user_joined_on_mitxpro) as user_joined_on_mitxpro
        , max(user_is_active_on_residential) as user_is_active_on_residential
        , max(user_joined_on_residential) as user_joined_on_residential
        , max(bootcamps_application_user_id) as bootcamps_application_user_id
        , max(user_is_active_on_bootcamps) as user_is_active_on_bootcamps
        , max(user_joined_on_bootcamps) as user_joined_on_bootcamps
        -- Fallback full_name in case the base row (most recent platform) has a null name.
        -- Cross-platform users may have their base row on a platform with null full_name.
        -- Takes the next account in base-row order that has a non-blank one, so the pick is stable.
        -- The key is nulled on rows without one rather than using FILTER (WHERE ...), which
        -- StarRocks can't parse on min_by. min_by skips null keys on Trino, StarRocks and DuckDB.
        , min_by(trim(full_name), case when trim(full_name) <> '' then row_num end) as agg_full_name
        -- Fallback address_state for cross-platform users whose base row is from a platform
        -- that null-codes address_state (e.g. Emeritus, Global Alumni, Residential).
        , min_by(address_state, case when address_state is not null then row_num end) as agg_address_state
    from ranked_users
    group by user_pk
)

-- Street, city and postal code come together from one account: the first in base-row order
-- that has any of them, with accounts that have a street or postal code ahead of ones that
-- have only a city (Residential), so a city-only account never replaces a fuller address.
-- Take one row rather than min_by per column, which skips NULLs on DuckDB and would fill
-- each part from a different account.
-- Rows are ordered by row_num, using the same convention as the demographic columns: the
-- latest signup date on the row, across every platform the row combines. The MITx row
-- combines a user's Learn, MITx Online and edX.org accounts but takes its address only from
-- MicroMasters, so a recent Learn or MITx Online signup can rank that address ahead of a newer
-- MITx Pro or Bootcamps one.
, ranked_addresses as (
    select
        user_pk
        , user_street_address
        , user_address_city
        , user_address_postal_code
        , row_number() over (
            partition by user_pk
            order by
                (
                    nullif(trim(user_street_address), '') is null
                    and nullif(trim(user_address_postal_code), '') is null
                ) asc nulls last
                , row_num asc nulls last
        ) as address_row_num
    from ranked_users
    where has_street_address
)

, address_view as (
    select
        user_pk
        , nullif(trim(user_street_address), '') as user_street_address
        , nullif(trim(user_address_city), '') as user_address_city
        , nullif(trim(user_address_postal_code), '') as user_address_postal_code
    from ranked_addresses
    where address_row_num = 1
)

-- A blank demographic on the base row is filled from the person's other accounts, in the
-- order Learn, MITx Online, then every other source (id_source_rank), newest first within
-- one. This ranking is separate from row_num so the base row and the address don't move.
-- A value the base row has is never replaced.
, ranked_fill as (
    select
        user_pk
        , address_country
        , highest_education
        , gender
        , birth_year
        , company
        , job_title
        , industry
        , row_num
        , coalesce(
            nullif(trim(company), '')
            , nullif(trim(job_title), '')
            , nullif(trim(industry), '')
        ) is not null as has_employment
        , row_number() over (
            partition by user_pk
            order by id_source_rank asc nulls last, row_num asc nulls last
        ) as fill_rank
    from ranked_users
)

-- One column at a time. The key is nulled on rows without a value, as for agg_full_name.
, fill_view as (
    select
        user_pk
        , min_by(
            nullif(trim(address_country), ''), case when nullif(trim(address_country), '') is not null then fill_rank end
        ) as fill_address_country
        , min_by(
            nullif(trim(highest_education), ''), case when nullif(trim(highest_education), '') is not null then fill_rank end
        ) as fill_highest_education
        , min_by(
            nullif(trim(gender), ''), case when nullif(trim(gender), '') is not null then fill_rank end
        ) as fill_gender
        , min_by(birth_year, case when birth_year is not null then fill_rank end) as fill_birth_year
    from ranked_fill
    group by user_pk
)

-- Company, job title and industry describe one job, so they come together from the first
-- account other than the base row that has any of them. The base row is left out so a
-- company it has cannot stop a job title from filling. Take one row rather than min_by per
-- column, which skips NULLs on DuckDB and would fill each from a different account.
, ranked_employment as (
    select
        user_pk
        , company
        , job_title
        , industry
        , row_number() over (partition by user_pk order by fill_rank asc nulls last) as employment_row_num
    from ranked_fill
    where has_employment and row_num > 1
)

, employment_view as (
    select
        user_pk
        , nullif(trim(company), '') as company
        , nullif(trim(job_title), '') as job_title
        , nullif(trim(industry), '') as industry
    from ranked_employment
    where employment_row_num = 1
)

-- The email on the person's Keycloak account, matched on user_global_id. Rows are still
-- grouped on the platform emails above, so where another row is grouped under this
-- email the row keeps its platform email, or the two rows would share one. A disabled
-- account is skipped, and so is a learner deactivated on MITx Online or MIT Learn: their
-- retire commands set is_active false and replace or clear the email but leave the Keycloak
-- account enabled with the real email on it. Either way the row keeps its platform email
-- as if it had no account.
, keycloak_email as (
    select
        agg_view.user_pk
        , lower(keycloak_users.user_email) as email
    from agg_view
    inner join {{ ref('stg__keycloak__app__postgres__user_entity') }} as keycloak_users
        on agg_view.user_global_id = keycloak_users.user_id
    left join base_info as email_owner
        on lower(keycloak_users.user_email) = email_owner.email
    where
        keycloak_users.user_is_enabled
        and (agg_view.user_is_active_on_mitxonline or agg_view.user_is_active_on_mitxonline is null)
        and (agg_view.user_is_active_on_mitlearn or agg_view.user_is_active_on_mitlearn is null)
        and keycloak_users.user_email is not null
        and (email_owner.user_pk is null or email_owner.user_pk = agg_view.user_pk)
)

select
    base.user_pk
    -- Reported as the platform. The key still hashes the two mitxonline id namespaces
    -- separately, or an application id and an open edX id of equal value would collide.
    , case
        when base.user_identity_source = 'mitxonline_openedx' then 'mitxonline'
        else base.user_identity_source
    end as user_pk_source
    , agg.user_global_id
    , agg.mitlearn_user_id
    , agg.mitlearn_openedx_user_id
    , agg.mitxonline_openedx_user_id
    , agg.mitxonline_application_user_id
    , agg.user_mitxonline_username
    , mitxonline_account_view.user_username as user_mitxonline_account_username
    , mitxonline_account_view.user_full_name as user_certificate_name
    , agg.mitxpro_openedx_user_id
    , agg.mitxpro_application_user_id
    , agg.user_mitxpro_username
    , agg.residential_openedx_user_id
    , agg.user_residential_username
    , agg.user_bootcamps_username
    , agg.edxorg_openedx_user_id
    , agg.user_edxorg_username
    , agg.emeritus_user_id
    , agg.global_alumni_user_id
    , agg.emeritus_identity_key
    , agg.global_alumni_identity_key
    , agg.micromasters_user_id
    , coalesce(keycloak_email.email, base.email) as email
    -- The email rows are grouped on, for joining to the emails the platforms hold.
    , base.email as platform_email
    , coalesce(nullif(trim(base.full_name), ''), agg.agg_full_name) as full_name
    -- A case, not coalesce(nullif(trim(...))), so a value the base row has comes out as is.
    , case
        when nullif(trim(base.address_country), '') is null then fill_view.fill_address_country else base.address_country
    end as address_country
    , case
        when nullif(trim(base.highest_education), '') is null then fill_view.fill_highest_education else base.highest_education
    end as highest_education
    , case when nullif(trim(base.gender), '') is null then fill_view.fill_gender else base.gender end as gender
    , coalesce(base.birth_year, fill_view.fill_birth_year) as birth_year
    , case when nullif(trim(base.company), '') is null then employment_view.company else base.company end as company
    , case when nullif(trim(base.job_title), '') is null then employment_view.job_title else base.job_title end as job_title
    , case when nullif(trim(base.industry), '') is null then employment_view.industry else base.industry end as industry
    , coalesce(base.address_state, agg.agg_address_state) as address_state
    , address_view.user_street_address
    , address_view.user_address_city
    , address_view.user_address_postal_code
    , latest_income.latest_income_usd
    , latest_income.latest_original_income
    , latest_income.latest_original_currency
    , learn_user_topic_interests.topic_interests as topic_interests
    , learn_profile.user_goals as goals
    , learn_profile.user_delivery_preference as delivery_preference
    , learn_profile.user_completed_onboarding as completed_onboarding
    , learn_profile.user_certificate_desired as certificate_desired
    , agg.user_is_active_on_mitlearn
    , agg.user_joined_on_mitlearn
    , agg.user_is_active_on_mitxonline
    , agg.user_joined_on_mitxonline
    , agg.user_is_active_on_edxorg
    , agg.user_joined_on_edxorg
    , agg.user_is_active_on_mitxpro
    , agg.user_joined_on_mitxpro
    , agg.user_is_active_on_residential
    , agg.user_joined_on_residential
    , agg.bootcamps_application_user_id
    , agg.user_is_active_on_bootcamps
    , agg.user_joined_on_bootcamps
from base_info as base
inner join agg_view as agg on base.user_pk = agg.user_pk
left join address_view on base.user_pk = address_view.user_pk
left join fill_view on base.user_pk = fill_view.user_pk
left join employment_view on base.user_pk = employment_view.user_pk
left join keycloak_email on base.user_pk = keycloak_email.user_pk
left join learn_profile on base.mitlearn_user_id = learn_profile.user_id
left join learn_user_topic_interests on learn_profile.profile_id = learn_user_topic_interests.profile_id
left join latest_income on agg.mitxonline_application_user_id = latest_income.user_id
left join mitxonline_account_view on agg.mitxonline_application_user_id = mitxonline_account_view.user_id
