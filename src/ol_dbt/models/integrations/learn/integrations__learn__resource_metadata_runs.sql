{#
  The runs MIT Learn's course-metadata document reads for each resource in
  integrations__learn__resource_metadata: its published, non-variant runs
  (LearningResource.published_runs), as Learn's loaders store them, one row per run.

  prices are what Learn's _resolve_run_prices keeps: empty for an archived run or a
  resource without a certificate. An OCW run's instructors are its course's
  instructor objects (ocw_instructors), which the ml location names as Learn's
  parse_instructors does; every other run's are names in order.
#}

with resources as (
    select * from {{ ref('integrations__learn__resource_metadata') }}
)

, mitxonline_courses as (
    select * from {{ ref('integrations__learn__mitxonline_courses') }}
)

, mitxonline_runs as (
    select * from {{ ref('integrations__learn__mitxonline_runs') }}
)

, mitxonline_programs as (
    select * from {{ ref('integrations__learn__mitxonline_programs') }}
)

, xpro_courses as (
    select * from {{ ref('integrations__learn__xpro_courses') }}
)

, xpro_runs as (
    select * from {{ ref('integrations__learn__xpro_runs') }}
)

, xpro_programs as (
    select * from {{ ref('integrations__learn__xpro_programs') }}
)

, ocw_courses as (
    select * from {{ ref('integrations__learn__ocw_courses') }}
)

, oll_courses as (
    select * from {{ ref('integrations__learn__oll_courses') }}
)

, mitpe_courses as (
    select * from {{ ref('integrations__learn__mitpe_courses') }}
)

, mitpe_programs as (
    select * from {{ ref('integrations__learn__mitpe_programs') }}
)

, mitpe_runs as (
    select * from {{ ref('integrations__learn__mitpe_runs') }}
)

, see_runs as (
    select * from {{ ref('integrations__learn__see_runs') }}
)

-- Learn's transform_levels keeps the OCW level labels it knows, as LevelType names
, ocw_course_levels as (
    select
        ocw_courses.readable_id
        , array_agg(
            case course_level.level_label
                when 'Undergraduate' then 'undergraduate'
                when 'Graduate' then 'graduate'
                when 'High School' then 'high_school'
                when 'Non-Credit' then 'noncredit'
            end
        ) as levels
    from ocw_courses
    cross join unnest(ocw_courses.level) as course_level (level_label)
    where course_level.level_label in ('Undergraduate', 'Graduate', 'High School', 'Non-Credit')
    group by ocw_courses.readable_id
)

, mitpe_items as (
    select
        readable_id
        , 'course' as resource_type
        , delivery
        , location
        , duration
        , price
        , instructors
    from mitpe_courses

    union all

    select
        readable_id
        , 'program' as resource_type
        , delivery
        , location
        , duration
        , price
        , instructors
    from mitpe_programs
)

, runs as (
    -- A run's languages are blank when it is in English or names none
    select
        'mitxonline' as platform_code
        , mitxonline_runs.readable_id
        , 'course' as resource_type
        , mitxonline_runs.run_id
        , mitxonline_runs.start_date
        , mitxonline_runs.end_date
        , mitxonline_runs.enrollment_start
        , mitxonline_runs.enrollment_end
        , cast(null as varchar) as semester
        , cast(null as integer) as year
        , '' as location
        , coalesce(mitxonline_courses.duration, '') as duration
        , mitxonline_courses.availability
        , case
            when mitxonline_runs.status = 'Archived' or not mitxonline_courses.certification
                then {{ null_decimal_array(12, 2) }}
            else mitxonline_runs.prices
        end as prices
        , 'USD' as currency
        , {{ array_of(["'online'"]) }} as delivery
        , mitxonline_runs.instructors
        , cast(null as varchar) as ocw_instructors
        , {{ null_varchar_array() }} as levels
        , case
            when nullif(mitxonline_runs.language, '') is not null and mitxonline_runs.language != 'en'
                then {{ array_of(['mitxonline_runs.language']) }}
        end as languages
    from mitxonline_runs
    inner join mitxonline_courses on mitxonline_runs.readable_id = mitxonline_courses.readable_id
    where mitxonline_runs.published and not mitxonline_runs.is_variant

    -- A program's one run has its id, and is current while the program has a page
    union all

    select
        'mitxonline' as platform_code
        , readable_id
        , 'program' as resource_type
        , readable_id as run_id
        , start_date
        , end_date
        , enrollment_start
        , enrollment_end
        , cast(null as varchar) as semester
        , cast(null as integer) as year
        , '' as location
        , coalesce(duration, '') as duration
        , availability
        , case when certification then prices end as prices
        , 'USD' as currency
        , {{ array_of(["'online'"]) }} as delivery
        , {{ null_varchar_array() }} as instructors
        , cast(null as varchar) as ocw_instructors
        , {{ null_varchar_array() }} as levels
        , {{ null_varchar_array() }} as languages
    from mitxonline_programs
    where has_page

    union all

    select
        {{ xpro_platform_code('xpro_courses.platform') }} as platform_code
        , xpro_runs.readable_id
        , 'course' as resource_type
        , xpro_runs.run_id
        , coalesce(xpro_runs.start_date, xpro_runs.enrollment_start) as start_date
        , xpro_runs.end_date
        , xpro_runs.enrollment_start
        , xpro_runs.enrollment_end
        , cast(null as varchar) as semester
        , cast(null as integer) as year
        , '' as location
        , coalesce(xpro_courses.duration, '') as duration
        , xpro_courses.availability
        , {{ array_of(['cast(xpro_runs.price as decimal(12, 2))']) }} as prices
        , 'USD' as currency
        , {{ array_of([learn_delivery('xpro_courses.format')]) }} as delivery
        , xpro_runs.instructors
        , cast(null as varchar) as ocw_instructors
        , {{ null_varchar_array() }} as levels
        , {{ null_varchar_array() }} as languages
    from xpro_runs
    inner join xpro_courses on xpro_runs.readable_id = xpro_courses.readable_id
    where xpro_runs.published

    union all

    select
        {{ xpro_platform_code('platform') }} as platform_code
        , readable_id
        , 'program' as resource_type
        , readable_id as run_id
        , coalesce(start_date, enrollment_start) as start_date
        , end_date
        , enrollment_start
        , cast(null as varchar) as enrollment_end
        , cast(null as varchar) as semester
        , cast(null as integer) as year
        , '' as location
        , coalesce(duration, '') as duration
        , availability
        , case when price > 0 then {{ array_of(['cast(price as decimal(12, 2))']) }} end as prices
        , 'USD' as currency
        , {{ array_of([learn_delivery('format')]) }} as delivery
        , instructors
        , cast(null as varchar) as ocw_instructors
        , {{ null_varchar_array() }} as levels
        , {{ null_varchar_array() }} as languages
    from xpro_programs

    -- An OCW course's one run has no dates, and no prices without a certificate
    union all

    select
        'ocw' as platform_code
        , ocw_courses.readable_id
        , 'course' as resource_type
        , ocw_courses.run_id
        , cast(null as varchar) as start_date
        , cast(null as varchar) as end_date
        , cast(null as varchar) as enrollment_start
        , cast(null as varchar) as enrollment_end
        , ocw_courses.term as semester
        , ocw_courses.year
        , '' as location
        , '' as duration
        , 'anytime' as availability
        , {{ null_decimal_array(12, 2) }} as prices
        , 'USD' as currency
        , {{ array_of(["'online'"]) }} as delivery
        , {{ null_varchar_array() }} as instructors
        , ocw_courses.instructors as ocw_instructors
        , ocw_course_levels.levels
        , {{ null_varchar_array() }} as languages
    from ocw_courses
    left join ocw_course_levels on ocw_courses.readable_id = ocw_course_levels.readable_id

    -- OLL sends its one run as archived, so it has no prices
    union all

    select
        'oll' as platform_code
        , readable_id
        , 'course' as resource_type
        , run_id
        , cast(null as varchar) as start_date
        , cast(null as varchar) as end_date
        , cast(null as varchar) as enrollment_start
        , cast(null as varchar) as enrollment_end
        , semester
        , year
        , '' as location
        , coalesce(duration, '') as duration
        , 'anytime' as availability
        , {{ null_decimal_array(12, 2) }} as prices
        , 'USD' as currency
        , {{ array_of(["'online'"]) }} as delivery
        , instructors
        , cast(null as varchar) as ocw_instructors
        , case when level is not null then {{ array_of(['level']) }} end as levels
        , {{ null_varchar_array() }} as languages
    from oll_courses
    where published

    -- An MIT PE run has its item's price, delivery, location and instructors
    union all

    select
        'mitpe' as platform_code
        , mitpe_runs.readable_id
        , mitpe_items.resource_type
        , mitpe_runs.run_id
        , mitpe_runs.start_date
        , mitpe_runs.end_date
        , cast(null as varchar) as enrollment_start
        , mitpe_runs.enrollment_end
        , cast(null as varchar) as semester
        , cast(null as integer) as year
        , mitpe_items.location
        , coalesce(mitpe_items.duration, '') as duration
        , 'dated' as availability
        , case
            when mitpe_items.price is not null
                then {{ array_of(['cast(mitpe_items.price as decimal(12, 2))']) }}
        end as prices
        , 'USD' as currency
        , {{ array_of(['mitpe_items.delivery']) }} as delivery
        , mitpe_items.instructors
        , cast(null as varchar) as ocw_instructors
        , {{ null_varchar_array() }} as levels
        , {{ null_varchar_array() }} as languages
    from mitpe_runs
    inner join mitpe_items on mitpe_runs.readable_id = mitpe_items.readable_id

    union all

    select
        'see' as platform_code
        , readable_id
        , 'course' as resource_type
        , run_id
        , start_date
        , end_date
        , cast(null as varchar) as enrollment_start
        , cast(null as varchar) as enrollment_end
        , cast(null as varchar) as semester
        , cast(null as integer) as year
        , location
        , coalesce(duration, '') as duration
        , availability
        -- Sloan's price is not always given; Learn's loader would fail on the offering
        , case when price is not null then {{ array_of(['cast(price as decimal(12, 2))']) }} end as prices
        , currency
        , delivery
        , instructors
        , cast(null as varchar) as ocw_instructors
        , {{ null_varchar_array() }} as levels
        , {{ null_varchar_array() }} as languages
    from see_runs
    where published
)

-- Only the runs of resources the document is rendered for
select runs.*
from runs
inner join resources
    on
        runs.platform_code = resources.platform_code
        and runs.readable_id = resources.readable_id
        and runs.resource_type = resources.resource_type
