with source as (
    select * from {{ source('ol_warehouse_raw_data', 'raw__oll__api__courses') }}
)

select
    course_id               as courserun_key
    , name                  as course_title
    , number                as course_number
    , org                   as course_org
    , short_description     as course_short_description
    , overview              as course_overview_html
    , effort                as course_effort
    , {{ adapter.quote('start') }}   as courserun_started_on
    , {{ adapter.quote('end') }}     as courserun_ended_on
    , retrieved_at
from source
