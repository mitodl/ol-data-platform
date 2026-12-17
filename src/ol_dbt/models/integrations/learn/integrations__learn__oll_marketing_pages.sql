{#
  integrations__learn__oll_marketing_pages
  One markdown page per published Open Learning Library course, built from the overview
  OLL's Open edX courses API returns, the body of the course's about page, to stand in
  for the copy MIT Learn scrapes (marketing_page_for_resources, stored as a ContentFile
  with file_type marketing_page and the resource URL as key). Columns are those of
  integrations__learn__marketing_pages, which unions every source.

  The overview is joined on the course key in the sheet's URL: the sheet's own run id
  lacks the term for some courses. A course with no overview has the sheet's
  description in its place. Instructors, level, duration and effort are the sheet's.
  Left out: the overview's "Access on edX" banner, about the course's edX run.
#}

with courses as (
    select
        *
        , {{ regexp_extract_or_null('url', "'/courses/([^/]+)'", 1) }} as courserun_key
    from {{ ref('integrations__learn__oll_courses') }}
    where published
)

, overview_lines as (
    select
        courserun_key
        , {{ html_to_markdown_lines(
            regexp_replace_all(
                'course_overview_html'
                , "'(?i)<section\\s+class=\"access-on-edx\">"
                    ~ "([^<]|<+[^/<]|<+/[^sS<]|<+/s[^eE<])*<+/section>'"
                , "''"
            )
        ) }} as overview_lines
    from {{ ref('stg__oll__api__courses') }}
)

, overviews as (
    select
        courserun_key
        , {{ markdown_tidy('overview_lines') }} as overview
    from overview_lines
)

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
            , {{ markdown_text_section('About', "coalesce(nullif(overviews.overview, ''), courses.description_markdown)") }}
            , {{ markdown_list_section(
                'Format'
                , array_filter_nonempty(
                    array_of([
                        "case when courses.level != '' then concat('Level: ', replace(courses.level, '_', ' ')) end"
                        , "case when courses.duration != '' then concat('Duration: ', courses.duration) end"
                        , "case when courses.time_commitment != '' then concat('Effort: ', courses.time_commitment) end"
                    ])
                )
                , bullets=true
            ) }}
            , {{ markdown_list_section('Instructors', 'courses.instructors', bullets=true) }}
        ) as page_markdown
    from converted as courses
    left join overviews on courses.courserun_key = overviews.courserun_key
)

-- Every section ends in a newline; the page does not.
, trimmed as (
    select
        *
        , {{ regexp_replace_all('page_markdown', "'\\n+$'", "''") }} as content
    from pages
)

select
    'oll' as etl_source
    , 'oll' as platform_code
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
