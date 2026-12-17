{#
  integrations__learn__marketing_pages
  One markdown page per Learn course or program, the text MIT Learn now gets by
  scraping each resource's public page (marketing_page_for_resources in
  learning_resources/tasks.py, stored as a run-less ContentFile with file_type
  marketing_page, extension .md and the URL as key, and embedded split on its
  headings), one model per source. OCW, MITx Online, xPRO and OLL pages are built
  from the platform's copy of the data the page renders. MIT PE and Sloan Executive
  Education have no such data, so theirs are built from the sections of the page.

  A program's page ends with a "## Program Contents" section holding the page of each
  of its courses that has one, in the program's order, as MIT Learn adds to the page it
  scrapes (build_program_children_content_bulk in learning_resources/utils.py). The
  courses of a child program count as the parent's. Unlike Learn's, the courses' headings
  move down two levels, so they stay under the program's when the page is split.

  (etl_source, readable_id) is the resource as Learn keys it. checksum is the
  MD5 of content, as Learn's ContentFile.save stores it.
#}

{%- set ns = namespace(course_content="course_pages.content") -%}
{%- for level in ["###", "##", "#"] -%}
    {%- set ns.course_content = "replace(" ~ ns.course_content ~ ", '\n" ~ level ~ " ', '\n##" ~ level ~ " ')" -%}
{%- endfor %}

with pages as (
    select * from {{ ref('integrations__learn__ocw_marketing_pages') }}
    union all
    select * from {{ ref('integrations__learn__mitxonline_marketing_pages') }}
    union all
    select * from {{ ref('integrations__learn__xpro_marketing_pages') }}
    union all
    select * from {{ ref('integrations__learn__mitpe_marketing_pages') }}
    union all
    select * from {{ ref('integrations__learn__see_marketing_pages') }}
    union all
    select * from {{ ref('integrations__learn__oll_marketing_pages') }}
)

, mitxonline_children as (
    select * from {{ ref('integrations__learn__mitxonline_program_children') }}
)

, program_course_links as (
    select
        'mitxonline' as etl_source
        , readable_id as program_readable_id
        , child_readable_id as course_readable_id
        , child_position as course_position
        , cast(null as bigint) as position_in_child
    from mitxonline_children
    where child_resource_type = 'course'
    union all
    -- A child program shown as a course does not have its courses among the parent's.
    -- Only a published program has a page.
    select
        'mitxonline' as etl_source
        , parents.readable_id as program_readable_id
        , courses.child_readable_id as course_readable_id
        , parents.child_position as course_position
        , courses.child_position as position_in_child
    from mitxonline_children as parents
    inner join mitxonline_children as courses on parents.child_readable_id = courses.readable_id
    inner join pages as child_pages
        on
            parents.child_readable_id = child_pages.readable_id
            and child_pages.etl_source = 'mitxonline'
            and child_pages.resource_type = 'program'
    where
        parents.child_resource_type = 'program'
        and parents.child_display_mode = 'course'
        and courses.child_resource_type = 'course'
    union all
    select
        'xpro' as etl_source
        , programs.program_readable_id
        , courses.course_readable_id
        , courses.position_in_program as course_position
        , cast(null as bigint) as position_in_child
    from {{ ref('stg__mitxpro__app__postgres__courses_course') }} as courses
    inner join {{ ref('stg__mitxpro__app__postgres__courses_program') }} as programs
        on courses.program_id = programs.program_id
    union all
    select
        'mitpe' as etl_source
        , program_readable_id
        , course_readable_id
        , course_position
        , cast(null as bigint) as position_in_child
    from {{ ref('int__mitpe__program_courses') }}
)

-- A course can be in a program twice: on its own and in a child program, or with its
-- title listed twice in MIT PE's feed
, program_courses as (
    select
        etl_source
        , program_readable_id
        , course_readable_id
        , min(course_position) as course_position
        , min(position_in_child) as position_in_child
    from program_course_links
    group by etl_source, program_readable_id, course_readable_id
)

-- Inner join: only published courses have a page
, program_contents as (
    select
        program_courses.etl_source
        , program_courses.program_readable_id
        , array_agg(
            {{ ns.course_content }}
            order by
                program_courses.course_position nulls last
                , program_courses.position_in_child nulls last
                , course_pages.readable_id nulls last
        ) as course_contents
    from program_courses
    inner join pages as course_pages
        on
            program_courses.etl_source = course_pages.etl_source
            and program_courses.course_readable_id = course_pages.readable_id
            and course_pages.resource_type = 'course'
    group by program_courses.etl_source, program_courses.program_readable_id
)

, pages_with_contents as (
    select
        pages.*
        , case
            when program_contents.course_contents is null then pages.content
            else concat(
                pages.content
                , '{{ "\n\n" }}## Program Contents{{ "\n\n" }}##'
                , {{ array_join('program_contents.course_contents', '\n\n##') }}
            )
        end as full_content
    from pages
    left join program_contents
        on
            pages.etl_source = program_contents.etl_source
            and pages.readable_id = program_contents.program_readable_id
            and pages.resource_type = 'program'
)

select
    etl_source
    , platform_code
    , resource_type
    , readable_id
    , {{ adapter.quote('key') }}
    , url
    , title
    , full_content as content
    , {{ md5_hex('full_content') }} as checksum
    , file_type
    , file_extension
from pages_with_contents
