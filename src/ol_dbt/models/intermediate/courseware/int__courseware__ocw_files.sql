{#
    Every page and resource int__ocw__content_files has for the OCW courses
    var('courseware_ocw_courses') selects, with what int__courseware__extraction_sources
    scopes them by: whether the file is an answer key, its section and parent page,
    and for a page, its role and the unit it belongs to. The rules are described there.
    A resource with no text (a video with no transcript, a file missing from the
    bucket) is kept: it has no body to read, but its description can link others.
    It is a table of its own because that model reads these files from many places,
    and Trino plans every reference to a CTE again (QUERY_HAS_TOO_MANY_STAGES).
#}
{% set ocw_context_sections = ['syllabus'] %}
{# about the course rather than its content; calendar rows still title and place sessions #}
{% set ocw_skipped_sections = ['calendar', 'related-resources', 'instructor-insights', 'download', 'resource-index'] %}
{% set ocw_textbook_section = "'^((open|online)-)?textbooks?(-|$)'" %}

with ocw_courses as (
    select
        course_slug
        , courserun_readable_id
    from {{ ref('int__ocw__live_courses') }}
    where
        courserun_readable_id is not null
        and course_slug in {{ courseware_ocw_course_filter() }}
)

-- A 3Play caption or PDF file repeats its video's transcript, so it is not read.
, ocw_content_files as (
    select
        courserun_readable_id
        , course_slug
        , content_file_key
        , content_type
        , title
        , description
        , file_extension
        , content_tags
        , case when is_3play_artifact then null else content end as content
    from {{ ref('int__ocw__content_files') }}
)

, ocw_named_files as (
    select
        ocw_file.courserun_readable_id
        , ocw_file.course_slug
        , ocw_file.content_file_key
        , ocw_file.content_type
        , ocw_file.title
        , ocw_file.description
        , ocw_file.file_extension
        , ocw_file.content
        , coalesce(ocw_file.content_tags, '') as content_tags
        , lower(coalesce(ocw_file.title, '')) as title_lower
        , {{ courseware_ocw_resource_name('ocw_file.content_file_key') }} as file_name
        , case
            when ocw_file.content_type = 'page'
                then {{ courseware_text_head(regexp_replace_all('substr(ocw_file.content, 1, 3000)', "'<[^>]*>'", "' '")) }}
            else {{ courseware_text_head('ocw_file.content') }}
        end as text_head
        , {{ courseware_answer_markers('ocw_file.content') }} as answer_markers
    from ocw_content_files as ocw_file
    inner join ocw_courses
        on ocw_file.course_slug = ocw_courses.course_slug
)

, ocw_files as (
    select
        courserun_readable_id
        , course_slug
        , content_file_key
        , content_type
        , title
        , description
        , file_extension
        -- a page's key is courses/<slug>/pages/<path>/; the course's root page has no path
        , {{ regexp_extract_or_null('content_file_key', "'/pages/(.+)$'", 1) }} as page_path
        , {{ regexp_extract_or_null('content_file_key', "'/pages/([^/]+)/'", 1) }} as section
        , {{ regexp_replace_all('content_file_key', "'[^/]+/$'", "''") }} as parent_key
        , (
            -- a section page's opening lists its problem sets and their solutions, so a
            -- page is judged without its opening
            {{ courseware_ocw_answer_resource(
                'file_name', 'title_lower', 'content_type', 'file_extension', 'content_tags'
                , "case when content_type != 'page' then text_head end", 'answer_markers'
            ) }}
            -- a page of "Answer:" entries on homework, e.g. virtual office hours
            or (
                content_type = 'page'
                and content_tags not like '%Videos%'
                and coalesce(answer_markers, 0) >= 3
                and {{ regexp_like('text_head', "'problem sets?|psets?|homework|exams?|quiz|midterm'") }}
            )
        )
        -- a page of problems and their solutions keeps its problems; its solution
        -- resources are left out on their own
        and not (
            content_type = 'page'
            and {{ regexp_like("concat(title_lower, ' ', file_name)", "'(and|&|with|/)[ _-]solutions?|solutions?[ _-](and|&)'") }}
        ) as is_solution
        , case
            when content_type = 'page' then {{ courseware_ocw_answers_removed('content') }}
            else content
        end as body
    from ocw_named_files
)

, ocw_page_children as (
    select
        parent_key as page_key
        , count(*) as child_count
    from ocw_files
    where page_path is not null
    group by parent_key
)

-- counted by section: RES.8-005's one Problem Solving Videos section has 11 child
-- pages with children of their own
, ocw_taught_by_groups as (
    select ocw_file.courserun_readable_id
    from ocw_files as ocw_file
    inner join ocw_page_children as children
        on ocw_file.content_file_key = children.page_key
    where
        ocw_file.page_path is not null
        and ocw_file.section not in ('{{ (ocw_context_sections + ocw_skipped_sections) | join("', '") }}')
        and not {{ regexp_like('ocw_file.section', ocw_textbook_section) }}
    group by ocw_file.courserun_readable_id
    having count(distinct ocw_file.section) >= 3
)

, ocw_pages as (
    select
        ocw_file.courserun_readable_id
        , ocw_file.course_slug
        , ocw_file.content_file_key as page_key
        , ocw_file.title
        , ocw_file.section
        , ocw_file.parent_key
        , ocw_file.body
        , length(ocw_file.page_path) - length(replace(ocw_file.page_path, '/', '')) as depth
        , coalesce(children.child_count, 0) > 0 as has_children
        , ocw_file.is_solution
        -- a solution page with children keeps them: "In-Class Questions and Video
        -- Solutions" holds the questions, and its own text and links are not read
        , case
            when ocw_file.is_solution and coalesce(children.child_count, 0) = 0 then 'solution'
            when ocw_file.section in ('{{ ocw_context_sections | join("', '") }}') then 'context'
            when ocw_file.section in ('{{ ocw_skipped_sections | join("', '") }}') then 'skipped'
            when
                grouped.courserun_readable_id is not null
                and {{ regexp_like('ocw_file.section', ocw_textbook_section) }}
                then 'reference'
            else 'unit'
        end as page_role
    from ocw_files as ocw_file
    left join ocw_page_children as children
        on ocw_file.content_file_key = children.page_key
    left join ocw_taught_by_groups as grouped
        on ocw_file.courserun_readable_id = grouped.courserun_readable_id
    where ocw_file.page_path is not null
)

-- A page with children is a unit, and so is a top-level section page; any other page
-- belongs to its parent's unit. A page whose parent the site does not publish is a unit
-- of its own (8.02T's visualizations/ pages have no visualizations page).
, ocw_unit_pages as (
    select
        pages.*
        , case
            when pages.has_children or pages.depth = 1 or parents.page_key is null then pages.page_key
            else pages.parent_key
        end as unit_key
        , pages.depth = 1 and not pages.has_children as is_flat_section
    from ocw_pages as pages
    left join ocw_pages as parents
        on pages.parent_key = parents.page_key
    where pages.page_role = 'unit'
)

select
    ocw_file.courserun_readable_id
    , ocw_file.course_slug
    , ocw_file.content_file_key
    , ocw_file.content_type
    , ocw_file.title
    , ocw_file.description
    , ocw_file.file_extension
    , ocw_file.page_path
    , ocw_file.section
    , ocw_file.parent_key
    , ocw_file.is_solution
    , ocw_file.body
    , pages.depth
    , pages.has_children
    , pages.page_role
    , unit_pages.unit_key
    , unit_pages.is_flat_section
from ocw_files as ocw_file
left join ocw_pages as pages
    on ocw_file.content_file_key = pages.page_key
left join ocw_unit_pages as unit_pages
    on ocw_file.content_file_key = unit_pages.page_key
