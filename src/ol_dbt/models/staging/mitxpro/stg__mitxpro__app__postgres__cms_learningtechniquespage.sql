with source as (
    {{ live_raw_rows('raw__xpro__app__postgres__cms_learningtechniquespage') }}
)

{{ deduplicate_raw_table(raw_table='raw__xpro__app__postgres__cms_learningtechniquespage', partition_columns='page_ptr_id') }}
, cleaned as (
    select
        page_ptr_id as wagtail_page_id
        , technique_items as cms_learningtechniquespage_techniques
    from most_recent_source
)

select * from cleaned
