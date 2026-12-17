{#
  integrations__learn__see_marketing_pages
  One markdown page per Sloan Executive Education course, built from the tabs of its
  page on executive.mit.edu, to stand in for the copy MIT Learn scrapes
  (marketing_page_for_resources, stored as a ContentFile with file_type marketing_page
  and the resource URL as key). Columns are those of
  integrations__learn__marketing_pages, which unions every source.

  The page has the course overview, the sample schedule or learning path, who should
  attend, and the faculty. A course with no page row, one hosted on a partner's site
  or whose page is gone, has the API's description in their place.
  Left out: prices and dates (resource metadata has them), and the tabs that are the
  same on every course that has them, how to enroll and about a partner (GetSmarter,
  Emeritus, IESE). So are the ends of two tabs: the overview's "Why choose MIT Sloan?"
  banner, and the schedule's list of dates and tuition. The reviews tab is filled in by the browser, so it has no text.
#}

with courses as (
    select * from {{ ref('integrations__learn__see_courses') }}
)

, course_pages as (
    select
        course_id
        , coursepage_sections
    from {{ ref('stg__see__web__course_pages') }}
)

, {{ page_sections_markdown_ctes(
    'course_pages'
    , 'course_id'
    , title='section_heading'
    , keep="section_name in ('overview', 'schedule', 'who-should-attend', 'faculty-and-team')"
    , html=regexp_replace_all(
        'section_html'
        , "'(?is)<h[1-6]\\b[^>]*>\\s*(why choose mit sloan\\?|course dates &amp; enrollment)\\s*</h[1-6]>.*$'"
        , "''"
    )
) }}

, description_lines as (
    select
        *
        , {{ html_to_markdown_lines('description') }} as description_lines
    from courses
)

, converted as (
    select
        *
        , {{ markdown_tidy('description_lines') }} as description_markdown
    from description_lines
)

, pages as (
    select
        courses.resource_type
        , courses.readable_id
        , courses.title
        , courses.url
        , concat(
            '# ', courses.title
            , '
'
            , coalesce(page_sections.sections_markdown, concat(courses.description_markdown, '
'), '')
        ) as page_markdown
    from converted as courses
    left join page_sections on courses.readable_id = page_sections.course_id
)

-- Every section ends in a newline; the page does not.
, trimmed as (
    select
        *
        , {{ regexp_replace_all('page_markdown', "'\\n+$'", "''") }} as content
    from pages
)

select
    'see' as etl_source
    , 'see' as platform_code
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
