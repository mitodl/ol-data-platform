-- The run- and resource-level fields MIT Learn writes into every content-file point
-- (ContentFileSerializer, keys of QDRANT_CONTENT_FILE_PARAM_MAP), one row per course
-- run of each content-file source but Canvas, as Learn's warehouse loaders would
-- store them. Canvas has its own model, integrations__learn__canvas_content_file_runs,
-- because QA has no Canvas courses to build it from.
with offerors as (
    select * from {{ ref('stg__mitlearn__app__postgres__learning_resources_learningresourceofferor') }}
)

, platforms as (
    select * from {{ ref('stg__mitlearn__app__postgres__learning_resources_learningresourceplatform') }}
)

, channels as (
    select * from {{ ref('stg__mitlearn__app__postgres__channels_channel') }}
)

, channel_units as (
    select * from {{ ref('stg__mitlearn__app__postgres__channels_channelunitdetail') }}
)

, mitxonline_runs as (
    select * from {{ ref('integrations__learn__mitxonline_runs') }}
)

, mitxonline_courses as (
    select * from {{ ref('integrations__learn__mitxonline_courses') }}
)

, xpro_runs as (
    select * from {{ ref('integrations__learn__xpro_runs') }}
)

, ocw_courses as (
    select * from {{ ref('integrations__learn__ocw_courses') }}
)

, oll_courses as (
    select * from {{ ref('integrations__learn__oll_courses') }}
)

-- Learn's offeror channel_url reads the offeror's first unit channel by id, and is
-- null when that channel is unpublished. Production raw keeps rows Learn deleted,
-- so a unit row counts only while its channel row is there.
, offeror_channels as (
    select
        channel_units.learningresourceofferor_code
        , channels.channel_type
        , channels.channel_name
        , channels.channel_is_published
        , row_number() over (
            partition by channel_units.learningresourceofferor_code
            order by channel_units.channel_id nulls last
        ) as channel_rank
    from channel_units
    inner join channels on channel_units.channel_id = channels.channel_id
    where channel_units.learningresourceofferor_code is not null
)

-- Each source's runs with the offeror and course numbers its Learn loader sets. A
-- course's course numbers are its primary number, then its cross-listed ones. xPRO
-- uses the course's readable id.
, runs as (
    select
        'mitxonline' as etl_source
        , mitxonline_runs.run_id as run_readable_id
        , mitxonline_runs.readable_id as resource_readable_id
        , mitxonline_runs.title as run_title
        , 'mitxonline' as platform_code
        , 'mitx' as offered_by_code
        , coalesce(mitxonline_courses.course_numbers, {{ empty_varchar_array() }}) as course_numbers
    from mitxonline_runs
    left join mitxonline_courses on mitxonline_runs.readable_id = mitxonline_courses.readable_id

    union all

    select
        'xpro' as etl_source
        , run_id as run_readable_id
        , readable_id as resource_readable_id
        , title as run_title
        , platform_code
        , 'xpro' as offered_by_code
        , {{ array_of(['readable_id']) }} as course_numbers
    from xpro_runs

    union all

    select
        'ocw' as etl_source
        , run_id as run_readable_id
        , readable_id as resource_readable_id
        , title as run_title
        , 'ocw' as platform_code
        , 'ocw' as offered_by_code
        , {{ array_concat(
            array_of(['course_number'])
            , 'coalesce(extra_course_numbers, ' ~ empty_varchar_array() ~ ')'
        ) }} as course_numbers
    from ocw_courses

    union all

    select
        'oll' as etl_source
        , run_id as run_readable_id
        , readable_id as resource_readable_id
        , title as run_title
        , 'oll' as platform_code
        , offered_by as offered_by_code
        , {{ array_of(['course_number']) }} as course_numbers
    from oll_courses
)

select
    runs.etl_source
    , runs.run_readable_id
    , runs.resource_readable_id
    , runs.run_title
    , runs.course_numbers
    , runs.platform_code
    , platforms.learningresourceplatform_name as platform_name
    , runs.offered_by_code
    , offerors.learningresourceofferor_name as offered_by_name
    , offerors.learningresourceofferor_display_facet as offered_by_display_facet
    , offeror_channels.channel_type as offered_by_channel_type
    , offeror_channels.channel_name as offered_by_channel_name
    , offeror_channels.channel_is_published as offered_by_channel_is_published
from runs
left join platforms on runs.platform_code = platforms.learningresourceplatform_code
left join offerors on runs.offered_by_code = offerors.learningresourceofferor_code
left join offeror_channels
    on
        runs.offered_by_code = offeror_channels.learningresourceofferor_code
        and offeror_channels.channel_rank = 1
