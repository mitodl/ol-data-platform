{#
  The children of each program in integrations__learn__resource_metadata, as MIT
  Learn's loaders link them, one row per child in position order. Learn links only a
  child it has published (or in test mode) on the program's platform, and its
  course-metadata document lists and counts only published children, so a child that
  is not in integrations__learn__resource_metadata is left out.

  relation_type is Learn's: a MITx Online child program shown as a course
  (display_mode 'course') is linked as a course (PROGRAM_COURSES), so it counts among
  the program's courses and its own children are not listed.
#}

with resources as (
    select * from {{ ref('integrations__learn__resource_metadata') }}
)

, mitxonline_program_children as (
    select * from {{ ref('integrations__learn__mitxonline_program_children') }}
)

, xpro_programs as (
    select * from {{ ref('integrations__learn__xpro_programs') }}
)

, mitpe_programs as (
    select * from {{ ref('integrations__learn__mitpe_programs') }}
)

-- Learn orders MITx Online children by position, and numbers a child program with
-- no position after the rest
, children as (
    select
        'mitxonline' as platform_code
        , readable_id
        , child_readable_id
        , child_resource_type
        , case
            when child_resource_type = 'program' and coalesce(child_display_mode, '') != 'course'
                then 'PROGRAM_PROGRAMS'
            else 'PROGRAM_COURSES'
        end as relation_type
        , child_position is null as unpositioned
        , coalesce(child_position, 0) as source_position
        , cast(0 as bigint) as source_order
    from mitxonline_program_children

    union all

    select
        {{ xpro_platform_code('xpro_programs.platform') }} as platform_code
        , xpro_programs.readable_id
        , trim(program_course.child_readable_id) as child_readable_id
        , 'course' as child_resource_type
        , 'PROGRAM_COURSES' as relation_type
        , false as unpositioned
        , 0 as source_position
        , program_course.course_order as source_order
    from xpro_programs
    cross join
        {{ unnest_with_ordinality("split(xpro_programs.courses, ',')", 'program_course', 'child_readable_id', 'course_order') }}

    union all

    select
        'mitpe' as platform_code
        , mitpe_programs.readable_id
        , program_course.child_readable_id
        , 'course' as child_resource_type
        , 'PROGRAM_COURSES' as relation_type
        , false as unpositioned
        , 0 as source_position
        , program_course.course_order as source_order
    from mitpe_programs
    cross join
        {{ unnest_with_ordinality('mitpe_programs.course_readable_ids', 'program_course', 'child_readable_id', 'course_order') }}
)

select
    children.platform_code
    , children.readable_id
    , children.child_readable_id
    , children.child_resource_type
    , children.relation_type
    , row_number() over (
        partition by children.platform_code, children.readable_id
        order by
            children.unpositioned nulls last
            , children.source_position nulls last
            , children.source_order nulls last
            , children.child_readable_id nulls last
    ) - 1 as position
from children
inner join resources as parents
    on
        children.platform_code = parents.platform_code
        and children.readable_id = parents.readable_id
        and parents.resource_type = 'program'
inner join resources as child_resources
    on
        children.platform_code = child_resources.platform_code
        and children.child_readable_id = child_resources.readable_id
        and children.child_resource_type = child_resources.resource_type
