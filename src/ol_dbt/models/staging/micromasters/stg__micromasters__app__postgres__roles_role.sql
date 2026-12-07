with source as (

    {{ live_raw_rows('raw__micromasters__app__postgres__roles_role') }}

)

, renamed as (

    select
        id as programrole_id
        , user_id
        , program_id
        , role as programrole_role
    from source

)

select * from renamed
