with source as (
    {{ live_raw_rows('raw__xpro__app__postgres__cms_usertestimonialspage') }}
)

{{ deduplicate_raw_table(raw_table='raw__xpro__app__postgres__cms_usertestimonialspage', partition_columns='page_ptr_id') }}
, cleaned as (
    select
        page_ptr_id as wagtail_page_id
        , heading as cms_usertestimonialspage_heading
        , subhead as cms_usertestimonialspage_subhead
        , items as cms_usertestimonialspage_testimonials
    from most_recent_source
)

select * from cleaned
