with source as (
    {{ live_raw_rows('raw__xpro__app__postgres__cms_learningoutcomespage') }}
)

{{ deduplicate_raw_table(raw_table='raw__xpro__app__postgres__cms_learningoutcomespage', partition_columns='page_ptr_id') }}
, cleaned as (
    select
        page_ptr_id as wagtail_page_id
        , heading as cms_learningoutcomespage_heading
        , sub_heading as cms_learningoutcomespage_subheading
        , outcome_items as cms_learningoutcomespage_outcomes
    from most_recent_source
)

select * from cleaned
