-- google_ads_campaign_renames rows that int__google_ads__campaign_names drops, for example a
-- mistyped campaign_id: their old history rows would get no course.
{{ config(severity='warn', meta={'dagster': {'ref': {'name': 'int__google_ads__campaign_names'}}}) }}

select renames.account_id, renames.campaign_id
from {{ ref('google_ads_campaign_renames') }} as renames
left join {{ ref('int__google_ads__campaign_names') }} as names
    on
        renames.account_id = names.account_id
        and renames.campaign_id = names.campaign_id
        and trim(renames.name) = names.name
where names.campaign_id is null
