-- The run- and resource-level content-file payload fields of each Canvas course, with
-- the columns of integrations__learn__content_file_runs. Learn's Canvas loader
-- creates no Course row, run title or offeror, so the run has no course numbers, an
-- empty title and no offeror.
with platforms as (
    select * from {{ ref('stg__mitlearn__app__postgres__learning_resources_learningresourceplatform') }}
)

, canvas_courses as (
    select * from {{ ref('integrations__learn__canvas_courses') }}
)

select
    'canvas' as etl_source
    , canvas_courses.run_id as run_readable_id
    , canvas_courses.readable_id as resource_readable_id
    , '' as run_title
    , {{ empty_varchar_array() }} as course_numbers
    , 'canvas' as platform_code
    , platforms.learningresourceplatform_name as platform_name
    , cast(null as varchar) as offered_by_code
    , cast(null as varchar) as offered_by_name
    , cast(null as boolean) as offered_by_display_facet
    , cast(null as varchar) as offered_by_channel_type
    , cast(null as varchar) as offered_by_channel_name
    , cast(null as boolean) as offered_by_channel_is_published
from canvas_courses
left join platforms on platforms.learningresourceplatform_code = 'canvas'
