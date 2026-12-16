with source as (
    {{ live_raw_rows('raw__xpro__app__postgres__cms_whoshouldenrollpage') }}
)

{{ deduplicate_raw_table(raw_table='raw__xpro__app__postgres__cms_whoshouldenrollpage', partition_columns='page_ptr_id') }}
, cleaned as (
    select
        page_ptr_id as wagtail_page_id
        , heading as cms_whoshouldenrollpage_heading
        , content as cms_whoshouldenrollpage_items
    from most_recent_source
)

select * from cleaned
