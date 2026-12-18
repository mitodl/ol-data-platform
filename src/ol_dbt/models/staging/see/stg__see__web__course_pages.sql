with source as (
    select * from {{ source('ol_warehouse_raw_data', 'raw__see__web__course_pages') }}
)

select
    course_id
    , url           as course_url
    , sections      as coursepage_sections
    , retrieved_at
from source
