{#
  integrations__learn__xpro_marketing_pages
  One markdown page per published xPRO course and program, the Emeritus and other
  partner courses xPRO lists included, built from its Wagtail CMS page and that
  page's section child pages, to stand in for the product page MIT Learn scrapes
  (marketing_page_for_resources, stored as a ContentFile with file_type
  marketing_page and the resource URL as key). Columns are those of
  integrations__learn__marketing_pages, which unions every source.

  The key is the xPRO product page URL, the url Learn's xPRO ETL gives the
  resource. platform_code is Learn's platform for it (xpro, emeritus, ...).

  ProductPage reads each section from its first live child page of the section's
  type, in Wagtail's tree order, and so does this model: the subhead, the overview
  (the page description when the overview page has no text), what you will learn,
  who should enroll, how you will learn, learner testimonials, faculty, a program's
  courses (when it has a course lineup page), and the time commitment, duration,
  format and CEUs.
  A lineup page's override_contents, a hand-picked course list, is not read: no live
  lineup page under a product page set it on 2026-12-10.
  Left out: prices and dates (resource metadata has them), the program's course
  list on each of its course pages (the subhead names the program), the for-teams
  and news sections, and the site's boilerplate.
#}

with courses as (
    select * from {{ ref('integrations__learn__xpro_courses') }}
    where published
)

, programs as (
    select * from {{ ref('integrations__learn__xpro_programs') }}
    where published
)

, product_pages as (
    select
        catalog_pages.wagtail_page_id
        , case when catalog_pages.course_id is not null then 'course' else 'program' end as resource_type
        , catalog_pages.page_subhead
        , catalog_pages.page_description
        , coalesce(course_ids.course_readable_id, program_ids.program_readable_id) as readable_id
    from {{ ref('int__mitxpro__catalog_pages') }} as catalog_pages
    left join {{ ref('stg__mitxpro__app__postgres__courses_course') }} as course_ids
        on catalog_pages.course_id = course_ids.course_id
    left join {{ ref('stg__mitxpro__app__postgres__courses_program') }} as program_ids
        on catalog_pages.program_id = program_ids.program_id
)

, resources as (
    select
        'course' as resource_type
        , readable_id
        , title
        , url
        , platform
        , duration
        , time_commitment
        , format
        , continuing_ed_credits
    from courses
    union all
    select
        'program' as resource_type
        , readable_id
        , title
        , url
        , platform
        , duration
        , time_commitment
        , format
        , continuing_ed_credits
    from programs
)

, wagtail_pages as (
    select * from {{ ref('stg__mitxpro__app__postgres__wagtail_page') }}
)

-- Wagtail's tree paths add 4 characters per level, so a child's path less its last 4
-- is its parent's path
, child_pages as (
    select
        product_pages.wagtail_page_id as parent_wagtail_page_id
        , children.wagtail_page_id
        , children.wagtail_page_path
    from product_pages
    inner join wagtail_pages as parents
        on product_pages.wagtail_page_id = parents.wagtail_page_id
    inner join wagtail_pages as children
        on parents.wagtail_page_path = substring(children.wagtail_page_path, 1, length(children.wagtail_page_path) - 4)
    where children.wagtail_page_is_live
)

{#- One CTE chain per section type. heading and html are the section page's columns,
    blocks its StreamField; the block_* JSON paths read one block, and an outcome or
    audience block's value is its text. headed_entries lists blocks as "###" headings
    with their text, the rest as list items. -#}
{%- set section_types = [
    {'name': 'overview', 'model': 'cms_courseoverviewpage', 'heading': 'cms_courseoverviewpage_heading',
     'html': 'cms_courseoverviewpage_overview'},
    {'name': 'outcomes', 'model': 'cms_learningoutcomespage', 'html': 'cms_learningoutcomespage_subheading',
     'blocks': 'cms_learningoutcomespage_outcomes', 'block_body': "'$.value'"},
    {'name': 'audience', 'model': 'cms_whoshouldenrollpage',
     'blocks': 'cms_whoshouldenrollpage_items', 'block_body': "'$.value'"},
    {'name': 'techniques', 'model': 'cms_learningtechniquespage',
     'blocks': 'cms_learningtechniquespage_techniques', 'block_heading': "'$.value.heading'",
     'block_body': "'$.value.sub_heading'"},
    {'name': 'testimonials', 'model': 'cms_usertestimonialspage', 'html': 'cms_usertestimonialspage_subhead',
     'blocks': 'cms_usertestimonialspage_testimonials', 'block_heading': "'$.value.name'",
     'block_subtitle': "'$.value.title'", 'block_body': "'$.value.quote'", 'headed_entries': true},
    {'name': 'faculty', 'model': 'cms_facultymemberspage', 'html': 'cms_facultymemberspage_subhead',
     'blocks': 'cms_facultymemberspage_faculty', 'block_heading': "'$.value.name'",
     'block_body': "'$.value.description'", 'headed_entries': true},
    {'name': 'lineup', 'model': 'cms_coursesinprogrampage', 'html': 'cms_coursesinprogrampage_body'},
] -%}

{%- for s in section_types %}

-- ProductPage reads the {{ s.name }} section from its first live {{ s.model }} child page.
-- Rich text is converted in two steps, a CTE each (see html_to_markdown_lines).
, {{ s.name }}_lines as (
    select
        child_pages.parent_wagtail_page_id as wagtail_page_id
        , {{ 'section_pages.' ~ s.heading if s.heading else 'cast(null as varchar)' }} as section_heading
        , {{ html_to_markdown_lines('section_pages.' ~ s.html) if s.html else 'cast(null as varchar)' }}
            as section_lines
        , {{ 'section_pages.' ~ s.blocks if s.blocks else 'cast(null as varchar)' }} as section_blocks
        , row_number() over (
            partition by child_pages.parent_wagtail_page_id order by child_pages.wagtail_page_path nulls last
        ) as section_rank
    from child_pages
    inner join {{ ref('stg__mitxpro__app__postgres__' ~ s.model) }} as section_pages
        on child_pages.wagtail_page_id = section_pages.wagtail_page_id
)

, {{ s.name }}_sections as (
    select
        wagtail_page_id
        , section_heading
        , {{ markdown_tidy('section_lines') }} as section_text
        , section_blocks
    from {{ s.name }}_lines
    where section_rank = 1
)
{%- if s.blocks %}

, {{ s.name }}_block_arrays as (
    select
        wagtail_page_id
        , {{ json_extract_json_array('section_blocks', "'$'") }} as blocks
    from {{ s.name }}_sections
)

, {{ s.name }}_block_values as (
    select
        block_arrays.wagtail_page_id
        , {{ s.name }}_items.block_order  -- noqa: RF01
        {%- if s.block_subtitle %}
        , concat(
            {{ json_extract_scalar(s.name ~ '_items.block', s.block_heading) }}  -- noqa: RF01
            , case
                when {{ json_extract_scalar(s.name ~ '_items.block', s.block_subtitle) }} != ''  -- noqa: RF01
                    then concat(', ', {{ json_extract_scalar(s.name ~ '_items.block', s.block_subtitle) }})  -- noqa: RF01
                else ''
            end
        ) as block_heading
        {%- elif s.block_heading %}
        , {{ json_extract_scalar(s.name ~ '_items.block', s.block_heading) }} as block_heading  -- noqa: RF01
        {%- else %}
        , cast(null as varchar) as block_heading
        {%- endif %}
        , {{ json_extract_scalar(s.name ~ '_items.block', s.block_body) }} as block_body_html  -- noqa: RF01
    from {{ s.name }}_block_arrays as block_arrays
    cross join {{ unnest_with_ordinality('block_arrays.blocks', s.name ~ '_items', 'block', 'block_order') }}  -- noqa: PRS
)

, {{ s.name }}_block_lines as (
    select
        *
        , {{ html_to_markdown_lines('block_body_html') }} as block_body_lines
    from {{ s.name }}_block_values
)

, {{ s.name }}_block_entries as (
    select
        *
        , {{ markdown_tidy('block_body_lines') }} as block_body
    from {{ s.name }}_block_lines
)

-- {{ "Each block as a \"###\" heading and its text" if s.headed_entries else "Each block as a list item, its further lines indented under it" }}
, {{ s.name }}_blocks as (
    select
        wagtail_page_id
        {%- if s.headed_entries %}
        , {{ array_join(
            "array_agg(" ~ dbt.concat([
                "'### '"
                , "coalesce(block_heading, '')"
                , "'\n'"
                , "case when coalesce(block_body, '') != '' then concat(block_body, '\n') else '' end"
            ]) ~ " order by block_order nulls last)"
            , '\n'
        ) }} as blocks_markdown
        {%- else %}
        , {{ array_join(
            "array_agg(" ~ dbt.concat([
                "'- '"
                , "case when coalesce(block_heading, '') != '' then concat(block_heading, ': ') else '' end"
                , regexp_replace_all("coalesce(block_body, '')", "'\\n+'", "'\n  '")
            ]) ~ " order by block_order nulls last)"
            , '\n'
        ) }} as blocks_markdown
        {%- endif %}
    from {{ s.name }}_block_entries
    group by wagtail_page_id
)

-- The section's text, then its blocks
, {{ s.name }}_markdown as (
    select
        sections.wagtail_page_id
        , sections.section_heading
        , sections.section_text
        , case
            when coalesce(sections.section_text, '') != '' and coalesce(blocks.blocks_markdown, '') != ''
                then concat(sections.section_text, '

', {{ strip_whitespace('blocks.blocks_markdown') }})
            when coalesce(sections.section_text, '') != '' then sections.section_text
            else {{ strip_whitespace('blocks.blocks_markdown') }}
        end as section_markdown
    from {{ s.name }}_sections as sections
    left join {{ s.name }}_blocks as blocks on sections.wagtail_page_id = blocks.wagtail_page_id
)
{%- else %}

, {{ s.name }}_markdown as (
    select
        wagtail_page_id
        , section_heading
        , section_text
        , section_text as section_markdown
    from {{ s.name }}_sections
)
{%- endif %}
{%- endfor %}

-- ProgramPage.course_pages: the live pages of the program's courses, by position, then
-- by title as Course's default ordering breaks ties
, program_courses as (
    select
        program_ids.program_readable_id as readable_id
        , array_agg(
            course_pages.page_title
            order by program_course_ids.position_in_program nulls last, program_course_ids.course_title nulls last
        ) as course_titles
    from {{ ref('stg__mitxpro__app__postgres__courses_course') }} as program_course_ids
    inner join {{ ref('stg__mitxpro__app__postgres__courses_program') }} as program_ids
        on program_course_ids.program_id = program_ids.program_id
    inner join {{ ref('int__mitxpro__catalog_pages') }} as course_pages
        on program_course_ids.course_id = course_pages.course_id
    where course_pages.page_is_live
    group by program_ids.program_readable_id
)

, description_lines as (
    select
        resources.*
        , product_pages.wagtail_page_id
        , product_pages.page_subhead
        , {{ html_to_markdown_lines('product_pages.page_description') }} as description_lines
    from resources
    left join product_pages
        on resources.resource_type = product_pages.resource_type and resources.readable_id = product_pages.readable_id
)

, converted as (
    select
        *
        , {{ markdown_tidy('description_lines') }} as description
    from description_lines
)

, pages as (
    select
        resources.resource_type
        , resources.readable_id
        , resources.title
        , resources.url
        , resources.platform
        , concat(
            '# ', resources.title
            , '
'
            , case
                when trim(coalesce(resources.page_subhead, '')) != ''
                    then concat(trim(resources.page_subhead), '
')
                else ''
            end
            , {{ markdown_text_section(
                'Overview'
                , "case when overview_markdown.wagtail_page_id is not null then " ~ dbt.concat([
                    "case when trim(coalesce(overview_markdown.section_heading, '')) != ''"
                    ~ " then concat('### ', trim(overview_markdown.section_heading), '\n') else '' end"
                    , "coalesce(nullif(overview_markdown.section_text, ''), resources.description, '')"
                ]) ~ " end"
            ) }}
            , {{ markdown_text_section('What you will learn', 'outcomes_markdown.section_markdown') }}
            , {{ markdown_text_section('Who should enroll', 'audience_markdown.section_markdown') }}
            , {{ markdown_text_section('How you will learn', 'techniques_markdown.section_markdown') }}
            , {{ markdown_text_section('What learners are saying', 'testimonials_markdown.section_markdown') }}
            , {{ markdown_text_section('Faculty', 'faculty_markdown.section_markdown') }}
            , {{ markdown_text_section(
                'Courses in this program'
                , "case when lineup_markdown.wagtail_page_id is not null and program_courses.course_titles is not null then "
                ~ dbt.concat([
                    "case when coalesce(lineup_markdown.section_text, '') != ''"
                    ~ " then concat(lineup_markdown.section_text, '\n\n') else '' end"
                    , "'- '"
                    , array_join('program_courses.course_titles', '\n- ')
                ]) ~ " end"
            ) }}
            , {{ markdown_list_section(
                'Format'
                , array_filter_nonempty(
                    array_of([
                        "case when resources.time_commitment != '' then concat('Time commitment: ', resources.time_commitment) end"
                        , "case when resources.duration != '' then concat('Duration: ', resources.duration) end"
                        , "case when resources.format != '' then concat('Format: ', resources.format) end"
                        , "case when resources.continuing_ed_credits > 0 then concat('CEUs: ', "
                        ~ regexp_replace_all(
                            "cast(cast(resources.continuing_ed_credits as decimal(10, 2)) as varchar)"
                            , "'\\.?0+$'"
                            , "''"
                        ) ~ ") end"
                    ])
                )
                , bullets=true
            ) }}
        ) as page_markdown
    from converted as resources
    left join overview_markdown on resources.wagtail_page_id = overview_markdown.wagtail_page_id
    left join outcomes_markdown on resources.wagtail_page_id = outcomes_markdown.wagtail_page_id
    left join audience_markdown on resources.wagtail_page_id = audience_markdown.wagtail_page_id
    left join techniques_markdown on resources.wagtail_page_id = techniques_markdown.wagtail_page_id
    left join testimonials_markdown on resources.wagtail_page_id = testimonials_markdown.wagtail_page_id
    left join faculty_markdown on resources.wagtail_page_id = faculty_markdown.wagtail_page_id
    left join lineup_markdown on resources.wagtail_page_id = lineup_markdown.wagtail_page_id
    left join program_courses
        on resources.resource_type = 'program' and resources.readable_id = program_courses.readable_id
)

-- Every section ends in a newline; the page does not.
, trimmed as (
    select
        *
        , {{ regexp_replace_all('page_markdown', "'\\n+$'", "''") }} as content
    from pages
)

select
    'xpro' as etl_source
    , {{ xpro_platform_code('platform') }} as platform_code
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
-- Learn's loader skips a platform it does not map, so the resource has no page there
where {{ xpro_platform_code('platform') }} is not null
