{#
  integrations__learn__ocw_marketing_pages
  One markdown page per OCW course, built from the course's data.json and its
  ocw-studio menu, to stand in for the course page MIT Learn scrapes from
  ocw.mit.edu (marketing_page_for_resources, stored as a ContentFile with
  file_type marketing_page and the course URL as key). Columns are those of
  integrations__learn__marketing_pages, which unions every source.

  The page has the sections of the rendered course page: description, the
  course image's caption and alt text, instructors, departments, level, topics,
  learning resource types and the "Browse Course Material" menu. The caption is
  image_metadata.caption, or the legacy course_image_metadata.description when
  that is empty; a resource_link shortcode in it is replaced by its link text,
  as the page renders it. The menu is the site's navmenu in ocw-studio. Studio
  keeps only the draft, so the menu is left out while it has an edit made since
  the site's last publish, rather than show labels ocw.mit.edu doesn't. Left out:
  the page's boilerplate (navigation, footer, donation and social links).
#}

{# A resource_link shortcode, its uuid and its link text in quotes, renders as the link text #}
{% set shortcode_open = "'\\{\\{%\\s*resource_link\\s+\"[^\"]*\"\\s+\"'" %}
{% set shortcode_close = "'\"\\s*%\\}\\}'" %}

with ocw_courses as (
    select
        courses.*
        , {{ regexp_replace_all(
            regexp_replace_all(
                "coalesce(live_courses.course_image_caption, nullif(courses.image_description, ''))"
                , shortcode_open
                , "''"
            )
            , shortcode_close
            , "''"
        ) }} as image_caption
    from {{ ref('integrations__learn__ocw_courses') }} as courses
    left join {{ ref('int__ocw__live_courses') }} as live_courses
        on courses.slug = concat('courses/', live_courses.course_slug)
)

-- Rich text is converted in two steps, a CTE each (see html_to_markdown_lines).
, course_rows as (
    select
        *
        , {{ html_to_markdown_lines('description') }} as description_lines
        , {{ html_to_markdown_lines('image_caption') }} as image_caption_lines
    from ocw_courses
)

, courses as (
    select
        *
        , {{ markdown_tidy('description_lines') }} as description_markdown
        , {{ markdown_tidy('image_caption_lines') }} as image_caption_markdown
    from course_rows
)

-- The caption, then the image's alt text, each on its own line when present
, course_images as (
    select
        readable_id
        , {{ array_join(
            array_filter_nonempty(
                array_of([
                    "image_caption_markdown"
                    , "case when image_alt != '' then concat('Image: ', image_alt) end"
                ])
            )
            , '\n'
        ) }} as image_markdown
    from courses
)

, departments as (
    select
        courses.readable_id
        , array_agg(
            {{ transform_ocw_department_number('department_numbers.department_number') }}
            order by department_numbers.department_number nulls last
        ) as department_names
    from courses
    cross join unnest(courses.departments) as department_numbers (department_number)
    group by courses.readable_id
)

, menus as (
    select
        websites.website_url_path
        , {{ json_path_values('contents.websitecontent_metadata', '$.leftnav[*].name') }} as menu_names
        , row_number() over (
            partition by websites.website_url_path
            order by contents.websitecontent_updated_on desc nulls last
        ) as menu_rank
        , coalesce(
            {{ from_iso8601_timestamp('contents.websitecontent_updated_on') }}
            <= {{ from_iso8601_timestamp('websites.website_publish_date_updated_on') }}
            , false
        ) as menu_is_published
    from {{ ref('stg__ocw__studio__postgres__websites_websitecontent') }} as contents
    inner join {{ ref('stg__ocw__studio__postgres__websites_website') }} as websites
        on contents.website_uuid = websites.website_uuid
    where contents.websitecontent_type = 'navmenu' and contents.websitecontent_deleted_on is null
)

, pages as (
    select
        courses.readable_id
        , courses.title
        , courses.url
        , concat(
            '# ', courses.title
            , '
'
            -- The number and the term it was taught in, e.g. "18.075 | Fall 2004"
            , {{ dbt.concat([
                array_join(
                    array_filter_nonempty(
                        array_of([
                            "courses.course_number"
                            , strip_whitespace(
                                "concat(coalesce(courses.term, ''), ' ', coalesce(cast(courses.year as varchar), ''))"
                            )
                        ])
                    )
                    , ' | '
                )
                , "'\n'"
            ]) }}
            , {{ markdown_text_section('Course description', 'courses.description_markdown') }}
            , {{ markdown_text_section('Course image', 'course_images.image_markdown') }}
            , {{ markdown_list_section(
                'Instructors', json_array_field_values('courses.instructors', 'title'), bullets=true
            ) }}
            , {{ markdown_list_section('Departments', 'departments.department_names') }}
            , {{ markdown_list_section('Level', 'courses.level') }}
            , {{ markdown_list_section('Topics', 'courses.ocw_topics') }}
            , {{ markdown_list_section('Learning resource types', 'courses.content_tags') }}
            , {{ markdown_list_section('Course material', 'menus.menu_names') }}
        ) as page_markdown
    from courses
    left join course_images on courses.readable_id = course_images.readable_id
    left join departments on courses.readable_id = departments.readable_id
    left join menus
        on courses.slug = menus.website_url_path and menus.menu_rank = 1 and menus.menu_is_published
)

-- Every section ends in a newline; the page does not.
, trimmed as (
    select
        *
        , {{ regexp_replace_all('page_markdown', "'\\n+$'", "''") }} as content
    from pages
)

select
    'ocw' as etl_source
    , 'ocw' as platform_code
    , 'course' as resource_type
    , readable_id
    , url as "key"
    , url
    , title
    , content
    , {{ md5_hex('content') }} as checksum
    , 'marketing_page' as file_type
    , '.md' as file_extension
from trimmed
