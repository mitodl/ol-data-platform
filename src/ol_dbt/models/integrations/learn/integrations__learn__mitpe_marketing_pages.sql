{#
  integrations__learn__mitpe_marketing_pages
  One markdown page per MIT Professional Education course and program, built from the
  sections of its page on professional.mit.edu, to stand in for the copy MIT Learn
  scrapes (marketing_page_for_resources, stored as a ContentFile with file_type
  marketing_page and the resource URL as key). Columns are those of
  integrations__learn__marketing_pages, which unions every source.

  The page is the site's body text, its tabs under their own headings, in the
  course's language, and its testimonials, then the duration, location and
  instructors from the courses feed. A course whose page could not be loaded has the
  feed's description in place of the sections.
  Left out: prices and dates (resource metadata has them), the brochure tab (a
  download form), and the donut charts of content, delivery method and level, which
  are stock definitions with each course's percentages.
#}

with resources as (
    select
        resource_type
        , readable_id
        , title
        , url
        , description
        , duration
        , location
        , instructors
    from {{ ref('integrations__learn__mitpe_courses') }}
    union all
    select
        resource_type
        , readable_id
        , title
        , url
        , description
        , duration
        , location
        , instructors
    from {{ ref('integrations__learn__mitpe_programs') }}
)

, course_pages as (
    select
        -- The page is keyed by the feed's url, a path on the site
        {{ url_join("'" ~ var("mitpe_url") ~ "'", 'course_url') }} as course_url
        , coursepage_sections
    from {{ ref('stg__mitpe__web__course_pages') }}
)

, {{ page_sections_markdown_ctes(
    'course_pages'
    , 'course_url'
    , title="case when section_name = 'testimonial-slider' then 'What learners are saying' else section_heading end"
    , keep="section_name in ('body', 'tab', 'testimonial-slider')"
        ~ " and lower(coalesce(section_heading, '')) not in ('brochure', 'folleto', 'folheto')"
    , html="replace(section_html, '<h3>Testimonials</h3>', '')"
) }}

, description_lines as (
    select
        *
        , {{ html_to_markdown_lines('description') }} as description_lines
    from resources
)

, converted as (
    select
        *
        , {{ markdown_tidy('description_lines') }} as description_markdown
    from description_lines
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
            , coalesce(page_sections.sections_markdown, concat(resources.description_markdown, '
'), '')
            , {{ markdown_list_section(
                'Format'
                , array_filter_nonempty(
                    array_of([
                        "case when resources.duration != '' then concat('Duration: ', resources.duration) end"
                        , "case when resources.location != '' then concat('Location: ', " ~ html_unescape('resources.location') ~ ") end"
                    ])
                )
                , bullets=true
            ) }}
            , {{ markdown_list_section('Instructors', 'resources.instructors', bullets=true) }}
        ) as page_markdown
    from converted as resources
    left join page_sections on resources.url = page_sections.course_url
)

-- Every section ends in a newline; the page does not.
, trimmed as (
    select
        *
        , {{ regexp_replace_all('page_markdown', "'\\n+$'", "''") }} as content
    from pages
)

select
    'mitpe' as etl_source
    , 'mitpe' as platform_code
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
