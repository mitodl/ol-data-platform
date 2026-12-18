-- Search campaigns with clicks on any day that the optimizer silently leaves out: a Program,
-- Course or Course in Program campaign no google_ads_campaign_courses row maps (usually a new
-- course code that needs a row), or a mapped campaign whose name has no USA, A, B or C region.
{{ config(severity='warn', meta={'dagster': {'ref': {'name': 'int__google_ads__campaign_courses'}}}) }}

with clicked as (
    select account_id, campaign_id
    from {{ ref('stg__google_ads__api__campaign_daily') }}
    where campaign_channel_type = 'SEARCH'
    group by account_id, campaign_id
    having sum(clicks) > 0
)

-- Finished campaigns reviewed on 2026-12-16: Cybersecurity has no optimizer course, the AI test
-- ended before generative_ai's data starts, and ad_opt_v2 also drops UAI's EU launch. List new
-- ones by id, not name pattern.
, known_exceptions as (
    select account_id, campaign_id
    from (
        values
        ('5413469800', 22785573578)
        , ('5413469800', 20848241671)
        , ('5413469800', 22779681744)
        , ('5413469800', 22928053196)
        , ('5413469800', 22922327757)
        , ('4192327444', 20554407820)
        , ('1002440211', 24192566058)
    ) as exceptions (account_id, campaign_id)
)

, unusable as (
    select
        names.account_id
        , names.campaign_id
        , case when courses.campaign_id is null then 'no course' else 'no region' end as reason
    from {{ ref('int__google_ads__campaign_names') }} as names
    inner join clicked
        on names.account_id = clicked.account_id and names.campaign_id = clicked.campaign_id
    left join {{ ref('int__google_ads__campaign_courses') }} as courses
        on names.account_id = courses.account_id and names.campaign_id = courses.campaign_id
    where
        names.name = names.latest_name
        and (
            (
                courses.campaign_id is null
                and (
                    names.latest_name like 'Program - %'
                    or names.latest_name like 'Course - %'
                    or names.latest_name like 'Course in Program - %'
                )
            )
            or (
                courses.campaign_id is not null
                and {{ google_ads_campaign_region('names.latest_name') }} is null
            )
        )
)

select unusable.account_id, unusable.campaign_id, unusable.reason
from unusable
left join known_exceptions
    on unusable.account_id = known_exceptions.account_id and unusable.campaign_id = known_exceptions.campaign_id
where known_exceptions.campaign_id is null
