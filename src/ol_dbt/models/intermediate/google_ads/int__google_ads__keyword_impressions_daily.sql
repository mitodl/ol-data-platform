-- ad_opt_v2's kw-day-impressions.csv (scripts/pull_keyword_impressions), before it drops
-- excluded campaigns and sums campaigns: the input for ads-optimizer's LiveKeywords.
with courses as (
    select account_id, campaign_id, course from {{ ref('int__google_ads__campaign_courses') }}
)

, current_names as (
    select account_id, campaign_id, latest_name
    from {{ ref('int__google_ads__campaign_names') }}
    where name = latest_name
)

, keyword_rows as (
    select
        keyword_daily.account_id
        , courses.course
        , keyword_daily.report_date
        , coalesce(current_names.latest_name, trim(keyword_daily.campaign_name)) as campaign_name
        , {{ google_ads_clean_keyword('keyword_daily.keyword_text') }} as keyword_text
        , keyword_daily.keyword_match_type
        , keyword_daily.impressions
    from {{ ref('stg__google_ads__api__keyword_daily') }} as keyword_daily
    left join courses
        on keyword_daily.account_id = courses.account_id and keyword_daily.campaign_id = courses.campaign_id
    left join current_names
        on keyword_daily.account_id = current_names.account_id and keyword_daily.campaign_id = current_names.campaign_id
    -- No history_start_date cutoff: LiveKeywords only reads the 90 days before each panel day.
    where
        {{ google_ads_is_search_campaign('keyword_daily.campaign_name', 'keyword_daily.campaign_channel_type') }}
        and keyword_daily.keyword_match_type in {{ google_ads_match_types() }}
        and {{ google_ads_search_network_only('courses.course', 'keyword_daily.ad_network_type') }}
)

select
    account_id
    , course
    , report_date
    , campaign_name
    , {{ google_ads_campaign_region('campaign_name') }} as campaign_region
    , keyword_text
    , {{ google_ads_match_type_title('keyword_match_type') }} as keyword_match_type
    , sum(impressions) as impressions
from keyword_rows
group by account_id, course, report_date, campaign_name, keyword_text, keyword_match_type
