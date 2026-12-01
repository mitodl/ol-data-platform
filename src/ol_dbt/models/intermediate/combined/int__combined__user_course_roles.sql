with combined_courseroles as (
    select * from {{ ref('int__combined__openedx_user_course_roles') }}
)

, user_course_role_seed_file as (
    select * from {{ ref('user_course_roles') }}
)

, seed_file_users as (
    select * from (
        select
            combined_courseroles.platform
            , combined_courseroles.user_username
            , combined_courseroles.user_email
            , combined_courseroles.hashed_user_email
            , combined_courseroles.user_full_name
            , row_number() over (
                partition by combined_courseroles.hashed_user_email, combined_courseroles.platform
                order by combined_courseroles.user_email desc
            ) as row_num
        from combined_courseroles
        inner join user_course_role_seed_file
            on combined_courseroles.hashed_user_email = user_course_role_seed_file.hashed_user_email
    ) as subquery
    where row_num = 1
)

select
    combined_courseroles.platform
    , combined_courseroles.platform_code
    , combined_courseroles.user_username
    , combined_courseroles.user_email
    , combined_courseroles.user_full_name
    , combined_courseroles.courserun_readable_id
    , combined_courseroles.organization
    , combined_courseroles.courseaccess_role
    , combined_courseroles.hashed_user_email
from combined_courseroles

union all

select
    user_course_role_seed_file.platform
    , case user_course_role_seed_file.platform
        when '{{ var("mitxonline") }}' then 'mitxonline'
        when '{{ var("edxorg") }}' then 'edxorg'
        when '{{ var("mitxpro") }}' then 'mitxpro'
        when '{{ var("residential") }}' then 'residential'
    end as platform_code
    , seed_file_users.user_username
    , seed_file_users.user_email
    , seed_file_users.user_full_name
    , user_course_role_seed_file.courserun_readable_id
    , user_course_role_seed_file.organization
    , user_course_role_seed_file.courseaccess_role
    , user_course_role_seed_file.hashed_user_email
from user_course_role_seed_file
left join combined_courseroles
    on
        user_course_role_seed_file.platform = combined_courseroles.platform
        and user_course_role_seed_file.hashed_user_email = combined_courseroles.hashed_user_email
        and user_course_role_seed_file.courserun_readable_id = combined_courseroles.courserun_readable_id
        and user_course_role_seed_file.courseaccess_role = combined_courseroles.courseaccess_role
left join seed_file_users
    on user_course_role_seed_file.hashed_user_email = seed_file_users.hashed_user_email
where combined_courseroles.hashed_user_email is null
