with source as (
    {{ live_raw_rows('raw__xpro__app__postgres__cms_courseoverviewpage') }}
)

{{ deduplicate_raw_table(raw_table='raw__xpro__app__postgres__cms_courseoverviewpage', partition_columns='page_ptr_id') }}
, cleaned as (
    select
        page_ptr_id as wagtail_page_id
        , heading as cms_courseoverviewpage_heading
        , overview as cms_courseoverviewpage_overview
    from most_recent_source
)

select * from cleaned
