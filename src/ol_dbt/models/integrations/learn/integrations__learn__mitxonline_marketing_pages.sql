{#
  integrations__learn__mitxonline_marketing_pages
  One markdown page per published MITx Online course and program with a product
  page, built from the Wagtail CMS page, to stand in for the product page MIT
  Learn scrapes (marketing_page_for_resources, stored as a ContentFile with
  file_type marketing_page and the resource URL as key). Columns are those of
  integrations__learn__marketing_pages, which unions every source.

  The key is the URL Learn's MITx Online ETL gives a resource with a product
  page (_learn_product_url_for_mitx_course and _for_mitx_program): its page on
  MIT Learn, /courses/p/ for a program shown as a course.

  The page has the CMS sections Learn's product page renders: description,
  about, what you'll learn, prerequisites, instructors with their titles and
  bios, length, effort, pace, certificate, a program's courses and tracks, and
  FAQs.
  Left out: prices (resource metadata has them; the certificate price is a run's
  ecommerce product), the "How you'll learn" cards, whose text is constant in
  MITx Online's code, and the page's boilerplate.
#}

with courses as (
    select * from {{ ref('integrations__learn__mitxonline_courses') }}
    where published and has_page
)

, programs as (
    select * from {{ ref('integrations__learn__mitxonline_programs') }}
    where published and has_page
)

, cms_pages as (
    select
        catalog_pages.wagtail_page_id
        , coalesce(course_ids.course_readable_id, program_ids.program_readable_id) as readable_id
    from {{ ref('int__mitxonline__catalog_pages') }} as catalog_pages
    left join {{ ref('stg__mitxonline__app__postgres__courses_course') }} as course_ids
        on catalog_pages.course_id = course_ids.course_id
    left join {{ ref('stg__mitxonline__app__postgres__courses_program') }} as program_ids
        on catalog_pages.program_id = program_ids.program_id
)

-- Rich text is converted in two steps, a CTE each (see html_to_markdown_lines).
, instructor_lines as (
    select
        links.wagtail_page_id
        , links.instructorpagelink_id
        , instructor_pages.instructor_name
        , instructor_pages.instructor_title
        , {{ html_to_markdown_lines('instructor_pages.instructor_bio_long') }} as instructor_bio_lines
    from {{ ref('stg__mitxonline__app__postgres__cms_instructorpagelink') }} as links
    inner join {{ ref('stg__mitxonline__app__postgres__cms_instructorpage') }} as instructor_pages
        on links.instructor_wagtail_page_id = instructor_pages.wagtail_page_id
)

, instructor_entries as (
    select
        *
        , {{ markdown_tidy('instructor_bio_lines') }} as instructor_bio
    from instructor_lines
)

, instructors as (
    select
        wagtail_page_id
        , {{ array_join(
            "array_agg(" ~ dbt.concat([
                "'### '"
                , "instructor_name"
                , "'\n'"
                , "case when trim(coalesce(instructor_title, '')) != '' then concat(instructor_title, '\n') else '' end"
                , "case when coalesce(instructor_bio, '') != '' then concat(instructor_bio, '\n') else '' end"
            ]) ~ " order by instructorpagelink_id nulls last)"
            , '\n'
        ) }} as instructors_markdown
    from instructor_entries
    group by wagtail_page_id
)

, faq_lines as (
    select
        wagtail_page_id
        , productpagefaq_id
        , productpagefaq_sort_order
        , productpagefaq_question
        , {{ html_to_markdown_lines('productpagefaq_answer') }} as answer_lines
    from {{ ref('stg__mitxonline__app__postgres__cms_productpagefaq') }}
)

, faq_entries as (
    select
        *
        , {{ markdown_tidy('answer_lines') }} as productpagefaq_answer
    from faq_lines
)

-- In the order the pages API lists them: sort_order, nulls last, then id
, faqs as (
    select
        wagtail_page_id
        , {{ array_join(
            "array_agg(" ~ dbt.concat([
                "'### '"
                , "productpagefaq_question"
                , "'\n'"
                , "coalesce(productpagefaq_answer, '')"
                , "'\n'"
            ]) ~ " order by productpagefaq_sort_order nulls last, productpagefaq_id nulls last)"
            , '\n'
        ) }} as faqs_markdown
    from faq_entries
    group by wagtail_page_id
)

, resources as (
    select
        'course' as resource_type
        , readable_id
        , title
        , {{ dbt.concat(["'" ~ var('mitlearn_url') ~ "/courses/'", "readable_id"]) }} as url
        , description
        , about
        , what_you_learn
        , prerequisites
        , duration
        , time_commitment
        -- Learn's Pace codes, as its product page labels them
        , replace(
            replace({{ array_join('pace', ', ') }}, 'self_paced', 'Self-paced')
            , 'instructor_paced', 'Instructor-paced'
        ) as pace
        , certification_type
    from courses
    union all
    select
        'program' as resource_type
        , readable_id
        , title
        , case
            when display_mode = 'course'
                then {{ dbt.concat(["'" ~ var('mitlearn_url') ~ "/courses/p/'", "readable_id"]) }}
            else {{ dbt.concat(["'" ~ var('mitlearn_url') ~ "/programs/'", "readable_id"]) }}
        end as url
        , description
        , about
        , what_you_learn
        , prerequisites
        , duration
        , time_commitment
        , cast(null as varchar) as pace
        , certification_type
    from programs
)

, resource_lines as (
    select
        resource_type
        , readable_id
        , title
        , url
        , {{ html_to_markdown_lines('description') }} as description
        , {{ html_to_markdown_lines('about') }} as about
        , {{ html_to_markdown_lines('what_you_learn') }} as what_you_learn
        , {{ html_to_markdown_lines('prerequisites') }} as prerequisites
        , duration
        , time_commitment
        , pace
        , certification_type
    from resources
)

, converted as (
    select
        resource_type
        , readable_id
        , title
        , url
        , {{ markdown_tidy('description') }} as description
        , {{ markdown_tidy('about') }} as about
        , {{ markdown_tidy('what_you_learn') }} as what_you_learn
        , {{ markdown_tidy('prerequisites') }} as prerequisites
        , duration
        , time_commitment
        , pace
        , certification_type
    from resource_lines
)

-- Each child of a program with its description on one line, as the program page
-- lists its courses. A child program shown as a course is listed with the
-- courses; any other child program (e.g. a track of the Statistics and Data
-- Science program) has its courses listed under the parent already, so it goes
-- in a section of its own.
, child_lines as (
    select
        children.readable_id
        , children.child_position
        , children.child_program_order
        , children.child_resource_type = 'program' and coalesce(children.child_display_mode, '') != 'course'
            as is_track
        , {{ dbt.concat([
            "child_pages.title"
            , "case when child_pages.description != '' then concat(': ', "
            ~ regexp_replace_all("child_pages.description", "'\\s*\\n+\\s*'", "' '")
            ~ ") else '' end"
        ]) }} as child_line
    from {{ ref('integrations__learn__mitxonline_program_children') }} as children
    inner join converted as child_pages
        on children.child_readable_id = child_pages.readable_id
)

, program_courses as (
    select
        readable_id
        , array_agg(child_line order by child_position nulls last, child_program_order nulls last) as course_lines
    from child_lines
    where not is_track
    group by readable_id
)

, program_tracks as (
    select
        readable_id
        , array_agg(child_line order by child_program_order nulls last) as track_lines
    from child_lines
    where is_track
    group by readable_id
)

, pages as (
    select
        resources.resource_type
        , resources.readable_id
        , resources.title
        , resources.url
        , concat(
            '# ', resources.title
            , '
'
            , case
                when coalesce(resources.description, '') != ''
                    then concat(resources.description, '
')
                else ''
            end
            , {{ markdown_text_section('About', 'resources.about') }}
            , {{ markdown_text_section("What you''ll learn", 'resources.what_you_learn') }}
            , {{ markdown_text_section('Prerequisites', 'resources.prerequisites') }}
            , {{ markdown_list_section(
                'Format'
                , array_filter_nonempty(
                    array_of([
                        "case when resources.duration != '' then concat('Length: ', resources.duration) end"
                        , "case when resources.time_commitment != '' then concat('Effort: ', resources.time_commitment) end"
                        , "case when resources.pace != '' then concat('Pace: ', resources.pace) end"
                        , "case when resources.certification_type != '' then concat('Certificate: ', resources.certification_type) end"
                    ])
                )
                , bullets=true
            ) }}
            , {{ markdown_list_section('Courses in this program', 'program_courses.course_lines', bullets=true) }}
            , {{ markdown_list_section('Tracks in this program', 'program_tracks.track_lines', bullets=true) }}
            , {{ markdown_text_section('Instructors', strip_whitespace('instructors.instructors_markdown')) }}
            , {{ markdown_text_section('Frequently asked questions', strip_whitespace('faqs.faqs_markdown')) }}
        ) as page_markdown
    from converted as resources
    left join cms_pages on resources.readable_id = cms_pages.readable_id
    left join instructors on cms_pages.wagtail_page_id = instructors.wagtail_page_id
    left join faqs on cms_pages.wagtail_page_id = faqs.wagtail_page_id
    left join program_courses
        on resources.resource_type = 'program' and resources.readable_id = program_courses.readable_id
    left join program_tracks
        on resources.resource_type = 'program' and resources.readable_id = program_tracks.readable_id
)

-- Every section ends in a newline; the page does not.
, trimmed as (
    select
        *
        , {{ regexp_replace_all('page_markdown', "'\\n+$'", "''") }} as content
    from pages
)

select
    'mitxonline' as etl_source
    , 'mitxonline' as platform_code
    , resource_type
    , readable_id
    , url as "key"
    , url
    , title
    , content
    , {{ md5_hex('content') }} as checksum
    , 'marketing_page' as file_type
    , '.md' as file_extension
from trimmed
