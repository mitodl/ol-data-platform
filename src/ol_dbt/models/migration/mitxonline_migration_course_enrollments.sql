-- The facts can hold several rows per user and run (re-enrollments, merged accounts,
-- regrades, reissued certificates); each CTE keeps one per platform
with enrollments as (
    select
        enrollment_key
        , order_id
        , platform
        , user_fk
        , courserun_fk
        , enrollment_is_active
        , enrollment_created_on
        , enrollment_mode
        , row_number() over (
            partition by platform, user_fk, courserun_fk
            order by enrollment_is_active desc nulls last, enrollment_created_on desc nulls last
        ) as row_num
    from {{ ref('tfact_enrollment') }}
    where platform in ('mitxpro', 'mitxonline') and enrollment_type = 'course'
)

-- An enrollment from a program purchase carries the program's order, so only a course run
-- line counts. A deferred enrollment keeps the order of the run it was bought for. The join
-- below keeps only the enrollment's own order, not tfact_enrollment_order's product match.
, xpro_orders as (
    select
        enrollment_orders.enrollment_key
        , orders.order_id
        , order_dates.date as order_date
        , orders.line_price
        , orders.discount_amount
        , orders.order_total_price_paid
        , orders.order_tax_amount
        , orders.order_tax_rate
        , xpro_order_headers.order_tax_country_code
        , xpro_order_headers.order_tax_rate_name
    from {{ ref('tfact_enrollment_order') }} as enrollment_orders
    inner join {{ ref('tfact_order') }} as orders
        on enrollment_orders.order_fk = orders.order_key
    inner join {{ ref('int__mitxpro__ecommerce_line') }} as order_lines
        on orders.line_id = cast(order_lines.line_id as varchar)
    left join {{ ref('dim_date') }} as order_dates
        on orders.order_date_key = order_dates.date_key
    left join {{ ref('stg__mitxpro__app__postgres__ecommerce_order') }} as xpro_order_headers
        on orders.order_id = xpro_order_headers.order_id
    where
        orders.platform = 'mitxpro'
        and orders.order_state = 'fulfilled'
        and order_lines.courserun_id is not null
)

-- The program order a course enrollment came with. The import lets that order upgrade the
-- enrollment, as MITx Online does for a program purchase.
, xpro_program_orders as (
    select
        enrollment_orders.enrollment_key
        , orders.order_id
    from {{ ref('tfact_enrollment_order') }} as enrollment_orders
    inner join {{ ref('tfact_order') }} as orders
        on enrollment_orders.order_fk = orders.order_key
    inner join {{ ref('int__mitxpro__ecommerce_line') }} as order_lines
        on orders.line_id = cast(order_lines.line_id as varchar)
    where
        orders.platform = 'mitxpro'
        and orders.order_state = 'fulfilled'
        and order_lines.program_id is not null
)

, grades as (
    select
        platform
        , user_fk
        , courserun_fk
        , grade_value
        , letter_grade
        , is_passing
        , {{ from_iso8601_timestamp('coalesce(grade_updated_on, grade_created_on)') }} as grade_changed_on
        , row_number() over (
            partition by platform, user_fk, courserun_fk
            order by grade_updated_on desc nulls last, grade_created_on desc nulls last, grade_id desc
        ) as row_num
    from {{ ref('tfact_grade') }}
    where platform in ('mitxpro', 'mitxonline')
)

-- A valid certificate ranks first, so a run reads as revoked only when no valid one is left
, certificates as (
    select
        platform
        , user_fk
        , courserun_fk
        , certificate_uuid
        , certificate_is_revoked
        , certificate_issued_on
        , row_number() over (
            partition by platform, user_fk, courserun_fk
            order by certificate_is_revoked asc nulls last, certificate_issued_on desc nulls last, certificate_id desc
        ) as row_num
    from {{ ref('tfact_certificate') }}
    where platform in ('mitxpro', 'mitxonline') and certificate_scope = 'course' and is_current = true
)

-- A few runs changed signatories mid-run; every certificate of a run takes its newest
-- certificate's revision, as in mitxonline_migration_course_runs
, xpro_run_revisions as (
    select
        courserun_id
        , certificate_page_revision_id
        , row_number() over (
            partition by courserun_id
            order by courseruncertificate_created_on desc nulls last, courseruncertificate_id desc
        ) as row_num
    from {{ ref('stg__mitxpro__app__postgres__courses_courseruncertificate') }}
    where certificate_page_revision_id is not null
)

, xpro_revisions as (
    select
        xpro_run_revisions.courserun_id
        , {{ json_array_field_values(
            json_query_string('revisions.wagtailcore_revision_content', "'$.signatories'"), 'value', 'integer'
        ) }} as signatory_ids
    from xpro_run_revisions
    inner join {{ ref('stg__mitxpro__app__postgres__cms_wagtailcore_revision') }} as revisions
        on xpro_run_revisions.certificate_page_revision_id = revisions.wagtailcore_revision_id
    where xpro_run_revisions.row_num = 1
)

-- The MITx Online signatory pages with the same names. The task creates the MITx Online
-- certificate page with these pages, so the two lists match.
, xpro_revision_signatories as (
    select
        xpro_revisions.courserun_id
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
    group by xpro_revisions.courserun_id
    -- A revision with a signatory missing from xPRO or MITx Online matches no revision
    having
        count(*) = count(mitxonline_signatories.wagtail_page_id)
        and count(*) = max({{ array_length('xpro_revisions.signatory_ids') }})
)

-- Every revision of each MITx Online course's certificate page, with its signatories
, mitxonline_revisions as (
    select
        course_pages.course_id
        , revisions.wagtailcore_revision_id
        , {{ array_sort(json_array_field_values(
            json_query_string('revisions.wagtailcore_revision_content', "'$.signatories'"), 'value', 'integer'
        )) }} as signatory_ids
    from {{ ref('stg__mitxonline__app__postgres__cms_coursepage') }} as course_pages
    inner join {{ ref('stg__mitxonline__app__postgres__cms_wagtail_page') }} as course_page
        on course_pages.wagtail_page_id = course_page.wagtail_page_id
    inner join {{ ref('stg__mitxonline__app__postgres__cms_wagtail_page') }} as certificate_page
        on
            certificate_page.wagtail_page_path like {{ dbt.concat(["course_page.wagtail_page_path", "'%'"]) }}
            and certificate_page.wagtail_page_path <> course_page.wagtail_page_path
            and certificate_page.wagtail_page_slug like 'certificate%'
    inner join {{ ref('stg__mitxonline__app__postgres__cms_wagtailcore_revision') }} as revisions
        on certificate_page.wagtail_page_id = cast(revisions.wagtail_page_id as bigint)
)

, mitxonline_certificate_revisions as (
    select
        course_id
        , signatory_ids
        , max(wagtailcore_revision_id) as certificate_page_revision_id
    from mitxonline_revisions
    group by course_id, signatory_ids
)

, xpro_compared as (
    select
        dim_user.mitxpro_application_user_id as source_user_id
        , dim_user.mitxonline_application_user_id as user_mitxonline_id
        -- The xPRO login email, not dim_user's email from the newest platform
        , lower(mitxpro_users.user_email) as user_email
        , {{ xpro_to_mitxonline_readable_id('xpro_runs.courserun_readable_id') }} as courserun_readable_id
        , mitxonline_runs.source_id as courserun_id
        , xpro_enrollment.enrollment_mode
        , xpro_enrollment.enrollment_is_active
        , xpro_enrollment.enrollment_created_on
        , xpro_grade.grade_value
        , xpro_grade.letter_grade
        , xpro_grade.is_passing
        , xpro_certificate.certificate_uuid
        , xpro_certificate.certificate_is_revoked
        , xpro_certificate.certificate_issued_on
        , mitxonline_certificate_revisions.certificate_page_revision_id
        , xpro_orders.order_id
        , xpro_orders.order_date
        , xpro_orders.line_price
        , xpro_orders.discount_amount
        , xpro_orders.order_total_price_paid
        , xpro_orders.order_tax_amount
        , xpro_orders.order_tax_rate
        , xpro_orders.order_tax_country_code
        , xpro_orders.order_tax_rate_name
        , xpro_program_orders.order_id as program_order_id
        , case
            when
                mitxonline_enrollment.user_fk is null
                and xpro_enrollment.enrollment_is_active
                and dim_user.user_is_active_on_mitxpro
                then 'new'
            -- An inactive enrollment or account is not migrated
            when mitxonline_enrollment.user_fk is null then null
            when ({{ is_distinct_from('xpro_enrollment.enrollment_is_active', 'mitxonline_enrollment.enrollment_is_active') }})
                then 'status_changed'
            -- xPRO wins only if it changed the grade after MITx Online last did
            when
                xpro_grade.user_fk is not null
                and (
                    mitxonline_grade.user_fk is null
                    or (
                        xpro_grade.grade_changed_on > mitxonline_grade.grade_changed_on
                        and (
                            {{ is_distinct_from('xpro_grade.grade_value', 'mitxonline_grade.grade_value') }}
                            or {{ is_distinct_from('xpro_grade.is_passing', 'mitxonline_grade.is_passing') }}
                        )
                    )
                )
                then 'grade_changed'
            when
                xpro_certificate.user_fk is not null
                and ({{ is_distinct_from('xpro_certificate.certificate_is_revoked', 'mitxonline_certificate.certificate_is_revoked') }})
                then 'certificate_changed'
        end as migration_status
    from enrollments as xpro_enrollment
    inner join {{ ref('dim_user') }} as dim_user
        on xpro_enrollment.user_fk = dim_user.user_pk
    inner join {{ ref('int__mitxpro__users') }} as mitxpro_users
        on dim_user.mitxpro_application_user_id = mitxpro_users.user_id
    inner join {{ ref('dim_course_run') }} as xpro_runs
        on
            xpro_enrollment.courserun_fk = xpro_runs.courserun_pk
            and xpro_runs.platform = 'mitxpro'
            and xpro_runs.is_current = true
    left join {{ ref('dim_course_run') }} as mitxonline_runs
        on
            {{ xpro_to_mitxonline_readable_id('xpro_runs.courserun_readable_id') }} = mitxonline_runs.courserun_readable_id
            and mitxonline_runs.platform = 'mitxonline'
            and mitxonline_runs.is_current = true
    left join enrollments as mitxonline_enrollment
        on
            xpro_enrollment.user_fk = mitxonline_enrollment.user_fk
            and mitxonline_runs.courserun_pk = mitxonline_enrollment.courserun_fk
            and mitxonline_enrollment.platform = 'mitxonline'
            and mitxonline_enrollment.row_num = 1
    left join grades as mitxonline_grade
        on
            xpro_enrollment.user_fk = mitxonline_grade.user_fk
            and mitxonline_runs.courserun_pk = mitxonline_grade.courserun_fk
            and mitxonline_grade.platform = 'mitxonline'
            and mitxonline_grade.row_num = 1
    left join certificates as mitxonline_certificate
        on
            xpro_enrollment.user_fk = mitxonline_certificate.user_fk
            and mitxonline_runs.courserun_pk = mitxonline_certificate.courserun_fk
            and mitxonline_certificate.platform = 'mitxonline'
            and mitxonline_certificate.row_num = 1
    left join grades as xpro_grade
        on
            xpro_enrollment.user_fk = xpro_grade.user_fk
            and xpro_enrollment.courserun_fk = xpro_grade.courserun_fk
            and xpro_grade.platform = 'mitxpro'
            and xpro_grade.row_num = 1
    left join certificates as xpro_certificate
        on
            xpro_enrollment.user_fk = xpro_certificate.user_fk
            and xpro_enrollment.courserun_fk = xpro_certificate.courserun_fk
            and xpro_certificate.platform = 'mitxpro'
            and xpro_certificate.row_num = 1
            -- A revoked certificate matters only if MITx Online has one to revoke
            and (xpro_certificate.certificate_is_revoked = false or mitxonline_certificate.user_fk is not null)
    left join xpro_revision_signatories
        on
            xpro_runs.source_id = xpro_revision_signatories.courserun_id
            and xpro_certificate.user_fk is not null
    left join xpro_orders
        on
            xpro_enrollment.enrollment_key = xpro_orders.enrollment_key
            and xpro_enrollment.order_id = xpro_orders.order_id
    left join xpro_program_orders
        on
            xpro_enrollment.enrollment_key = xpro_program_orders.enrollment_key
            and xpro_enrollment.order_id = xpro_program_orders.order_id
    left join {{ ref('int__mitxonline__course_runs') }} as mitxonline_run_courses
        on mitxonline_runs.source_id = mitxonline_run_courses.courserun_id
    left join mitxonline_certificate_revisions
        on
            mitxonline_run_courses.course_id = mitxonline_certificate_revisions.course_id
            and xpro_revision_signatories.mitxonline_signatory_ids = mitxonline_certificate_revisions.signatory_ids
    where
        xpro_enrollment.platform = 'mitxpro'
        and xpro_enrollment.row_num = 1
        -- DEMO runs are staff previews
        and coalesce(xpro_runs.courserun_title, '') not like 'DEMO%'
)

, xpro_course_enrollments as (
    select
        'xpro' as source
        , migration_status
        , source_user_id
        , user_mitxonline_id
        , user_email
        , courserun_readable_id
        , courserun_id
        -- no-id-professional is xPRO's paid mode
        , case when enrollment_mode = 'audit' then 'audit' else 'verified' end as courserunenrollment_enrollment_mode
        , enrollment_is_active as courserunenrollment_is_active
        , enrollment_created_on as courserunenrollment_created_on
        , grade_value as courserungrade_grade
        , letter_grade as courserungrade_letter_grade
        , is_passing as courserungrade_is_passing
        , certificate_uuid as courseruncertificate_uuid
        , certificate_is_revoked as courseruncertificate_is_revoked
        , certificate_issued_on as courseruncertificate_created_on
        , certificate_page_revision_id
        , order_id as source_order_id
        , order_date
        , line_price as order_list_price
        , discount_amount as order_discount_amount
        , order_total_price_paid
        , order_tax_amount
        , order_tax_rate
        , order_tax_country_code
        , order_tax_rate_name
        , program_order_id as source_program_order_id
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
    , courserun_readable_id
    , courserun_id
    , courserunenrollment_enrollment_mode
    , courserunenrollment_is_active
    , courserunenrollment_created_on
    , courserungrade_grade
    , courserungrade_letter_grade
    , courserungrade_is_passing
    , courseruncertificate_uuid
    , courseruncertificate_is_revoked
    , courseruncertificate_created_on
    , certificate_page_revision_id
    , source_order_id
    , order_date
    , order_list_price
    , order_discount_amount
    , order_total_price_paid
    , order_tax_amount
    , order_tax_rate
    , order_tax_country_code
    , order_tax_rate_name
    , source_program_order_id
from xpro_course_enrollments
