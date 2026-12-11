-- is_current ranks program certificates by certificate ID, so a revoked certificate and
-- its reissue can both be current. A valid one ranks first, so a program reads as revoked
-- only when no valid certificate is left
with certificates as (
    select
        platform
        , user_fk
        , program_fk
        , certificate_id
        , certificate_uuid
        , certificate_is_revoked
        , certificate_issued_on
        , row_number() over (
            partition by platform, user_fk, program_fk
            order by certificate_is_revoked asc nulls last, certificate_issued_on desc nulls last, certificate_id desc
        ) as row_num
    from {{ ref('tfact_certificate') }}
    where platform in ('mitxpro', 'mitxonline') and certificate_scope = 'program' and is_current = true
)

-- The signatories on each xPRO program certificate page revision
, xpro_revisions as (
    select
        wagtailcore_revision_id
        , {{ json_array_field_values(
            json_query_string('wagtailcore_revision_content', "'$.signatories'"), 'value', 'integer'
        ) }} as signatory_ids
    from {{ ref('stg__mitxpro__app__postgres__cms_wagtailcore_revision') }}
    where wagtailcore_revision_id in (
        select distinct xpro_certificates.certificate_page_revision_id
        from {{ ref('stg__mitxpro__app__postgres__courses_programcertificate') }} as xpro_certificates
        where xpro_certificates.certificate_page_revision_id is not null
    )
)

-- The MITx Online signatory pages with the same names. The task matches signatories by name,
-- like the course certificate page.
, xpro_revision_signatories as (
    select
        xpro_revisions.wagtailcore_revision_id
        , {{ array_sort(
            'array_distinct(' ~ array_agg_filter(
                'mitxonline_signatories.wagtail_page_id'
                , 'mitxonline_signatories.wagtail_page_id is not null'
            ) ~ ')'
        ) }} as mitxonline_signatory_ids
    from xpro_revisions
    cross join
        {{ unnest_sequence(array_length('xpro_revisions.signatory_ids'), 'signatory_positions', 'position') }}
    inner join {{ ref('stg__mitxpro__app__postgres__cms_signatorypage') }} as xpro_signatories
        on {{ element_at_array('xpro_revisions.signatory_ids', 'signatory_positions.position') }} = xpro_signatories.wagtail_page_id
    left join {{ ref('stg__mitxonline__app__postgres__cms_signatorypage') }} as mitxonline_signatories
        on xpro_signatories.cms_signatorypage_name = mitxonline_signatories.signatorypage_name
    -- unnest_sequence needs a length of 1 or more
    where {{ array_length('xpro_revisions.signatory_ids') }} > 0
    group by xpro_revisions.wagtailcore_revision_id
    -- A revision with a signatory missing from xPRO or MITx Online matches no revision
    having
        count(*) = count(mitxonline_signatories.wagtail_page_id)
        and count(*) = max({{ array_length('xpro_revisions.signatory_ids') }})
)

-- Every revision of each MITx Online program's certificate page, with its signatories
, mitxonline_revisions as (
    select
        program_pages.program_id
        , revisions.wagtailcore_revision_id
        , {{ array_sort(json_array_field_values(
            json_query_string('revisions.wagtailcore_revision_content', "'$.signatories'"), 'value', 'integer'
        )) }} as signatory_ids
    from {{ ref('stg__mitxonline__app__postgres__cms_programpage') }} as program_pages
    inner join {{ ref('stg__mitxonline__app__postgres__cms_wagtail_page') }} as program_page
        on program_pages.wagtail_page_id = program_page.wagtail_page_id
    inner join {{ ref('stg__mitxonline__app__postgres__cms_wagtail_page') }} as certificate_page
        on
            certificate_page.wagtail_page_path like {{ dbt.concat(["program_page.wagtail_page_path", "'%'"]) }}
            and certificate_page.wagtail_page_path <> program_page.wagtail_page_path
            and certificate_page.wagtail_page_slug like 'certificate%'
    inner join {{ ref('stg__mitxonline__app__postgres__cms_wagtailcore_revision') }} as revisions
        on certificate_page.wagtail_page_id = cast(revisions.wagtail_page_id as bigint)
)

-- The newest revision of each program's certificate page per signatory set
, mitxonline_certificate_revisions as (
    select
        program_id
        , signatory_ids
        , max(wagtailcore_revision_id) as certificate_page_revision_id
    from mitxonline_revisions
    group by program_id, signatory_ids
)

, xpro_compared as (
    select
        dim_user.mitxpro_application_user_id as source_user_id
        , dim_user.mitxonline_application_user_id as user_mitxonline_id
        -- The xPRO login email, not dim_user's email from the newest platform
        , lower(mitxpro_users.user_email) as user_email
        , xpro_programs.program_title
        , {{ xpro_to_mitxonline_readable_id('xpro_programs.program_readable_id') }} as program_readable_id
        , cast(mitxonline_programs.source_id as bigint) as program_id
        , xpro_certificate.certificate_uuid
        , xpro_certificate.certificate_is_revoked
        , xpro_certificate.certificate_issued_on
        , mitxonline_certificate_revisions.certificate_page_revision_id
        , case
            when
                mitxonline_certificate.user_fk is null
                and not xpro_certificate.certificate_is_revoked
                and dim_user.user_is_active_on_mitxpro
                then 'new'
            -- A revoked certificate or inactive account is not migrated
            when mitxonline_certificate.user_fk is null then null
            when ({{ is_distinct_from('xpro_certificate.certificate_is_revoked', 'mitxonline_certificate.certificate_is_revoked') }})
                then 'certificate_changed'
        end as migration_status
    from certificates as xpro_certificate
    inner join {{ ref('dim_user') }} as dim_user
        on xpro_certificate.user_fk = dim_user.user_pk
    inner join {{ ref('int__mitxpro__users') }} as mitxpro_users
        on dim_user.mitxpro_application_user_id = mitxpro_users.user_id
    inner join {{ ref('dim_program') }} as xpro_programs
        on
            xpro_certificate.program_fk = xpro_programs.program_pk
            and xpro_programs.platform_code = 'mitxpro'
    left join {{ ref('dim_program') }} as mitxonline_programs
        on
            {{ xpro_to_mitxonline_readable_id('xpro_programs.program_readable_id') }} = mitxonline_programs.program_readable_id
            and mitxonline_programs.platform_code = 'mitxonline'
    left join {{ ref('stg__mitxpro__app__postgres__courses_programcertificate') }} as xpro_certificate_record
        on xpro_certificate.certificate_id = cast(xpro_certificate_record.programcertificate_id as varchar)
    left join xpro_revision_signatories
        on xpro_certificate_record.certificate_page_revision_id = xpro_revision_signatories.wagtailcore_revision_id
    left join mitxonline_certificate_revisions
        on
            cast(mitxonline_programs.source_id as bigint) = mitxonline_certificate_revisions.program_id
            and xpro_revision_signatories.mitxonline_signatory_ids = mitxonline_certificate_revisions.signatory_ids
    left join certificates as mitxonline_certificate
        on
            xpro_certificate.user_fk = mitxonline_certificate.user_fk
            and mitxonline_programs.program_pk = mitxonline_certificate.program_fk
            and mitxonline_certificate.platform = 'mitxonline'
            and mitxonline_certificate.row_num = 1
    where xpro_certificate.platform = 'mitxpro' and xpro_certificate.row_num = 1
)

, xpro_program_certificates as (
    select
        'xpro' as source
        , migration_status
        , source_user_id
        , user_mitxonline_id
        , user_email
        , program_title
        , program_readable_id
        , program_id
        , certificate_uuid as programcertificate_uuid
        , certificate_is_revoked as programcertificate_is_revoked
        , certificate_issued_on as program_certificate_issued_on
        , certificate_page_revision_id
    from xpro_compared
    where migration_status is not null
)

-- Add each new source as a CTE and union all it here
select
    source
    , migration_status
    , source_user_id
    , user_mitxonline_id
    , user_email
    , program_title
    , program_readable_id
    , program_id
    , programcertificate_uuid
    , programcertificate_is_revoked
    , program_certificate_issued_on
    , certificate_page_revision_id
from xpro_program_certificates
