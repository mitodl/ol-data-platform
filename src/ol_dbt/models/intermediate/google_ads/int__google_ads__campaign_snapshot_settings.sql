-- ad_opt_v2's snapshot_fixes: the history misses some settings (a budget set only at creation,
-- an extended end date), so each day's snapshot of a live Search campaign sets its budget,
-- start and end from just after the last setting change before it was taken. Snapshots
-- begin 2026-11-13, so a setting that changed and changed back before then stays as replayed.
-- A table of its own: inlined in int__google_ads__campaign_versions, it pushes that query past
-- Trino's stage limit.
{%- set setting_types = "('budget', 'campaign_status', 'campaign_start', 'campaign_end')" %}

with changes as (
    select
        course
        , campaign_name
        , change_order
        , change_at
        , {{ timestamptz_to_local_date('change_at', google_ads_default_time_zone()) }} as change_date
        , change_type
    from {{ ref('int__google_ads__campaign_changes') }}
    where course is not null
)

, snapshots as (
    select
        snapshots.snapshot_date
        , snapshots.campaign_snapshot_retrieved_at
        , courses.course
        , courses.campaign_name
        , cast(snapshots.campaign_budget_amount as decimal(12, 2)) as budget
        , {{ timestamptz_to_local_date('snapshots.campaign_start_at', google_ads_default_time_zone()) }}
        as campaign_start
        , {{ timestamptz_to_local_date('snapshots.campaign_end_at', google_ads_default_time_zone()) }}
        as campaign_end
    from {{ ref('stg__google_ads__api__campaign_snapshots') }} as snapshots
    inner join {{ ref('int__google_ads__campaign_courses') }} as courses
        on snapshots.account_id = courses.account_id and snapshots.campaign_id = courses.campaign_id
    where
        courses.course is not null
        and snapshots.campaign_status = 'ENABLED'
        and courses.campaign_name like '%Search%' and courses.campaign_name not like '%Experiment%'
)

-- A snapshot's anchor is the campaign's last setting change before it was taken, or its first
-- change of any kind when it has no setting change yet; a campaign with no change is skipped.
-- change_order follows change_at, so the anchor's date is the matching max or min date.
, snapshot_anchors as (
    select
        snapshots.course
        , snapshots.campaign_name
        , snapshots.snapshot_date
        , snapshots.budget
        , snapshots.campaign_start
        , snapshots.campaign_end
        , coalesce(
            max(case when changes.change_type in {{ setting_types }} then changes.change_order end)
            , min(changes.change_order)
        ) as change_order
        , coalesce(
            max(case when changes.change_type in {{ setting_types }} then changes.change_date end)
            , min(changes.change_date)
        ) as change_date
    from snapshots
    inner join changes
        on
            snapshots.course = changes.course
            and snapshots.campaign_name = changes.campaign_name
            -- Not the snapshot's day: a change later that day must win over the earlier snapshot.
            and changes.change_at <= snapshots.campaign_snapshot_retrieved_at
    where coalesce(snapshots.campaign_end, date '9999-12-31') >= snapshots.snapshot_date
    group by
        snapshots.course
        , snapshots.campaign_name
        , snapshots.snapshot_date
        , snapshots.budget
        , snapshots.campaign_start
        , snapshots.campaign_end
)

-- Each anchor keeps its latest snapshot's value per setting: a later snapshot that differs
-- again replaces the earlier fix from the same point, as the replay's sort keeps it last.
select
    course
    , campaign_name
    , change_order
    , change_date
    , setting
    , max_by(setting_value, snapshot_date) as setting_value
from (
    select
        snapshot_anchors.course
        , snapshot_anchors.campaign_name
        , snapshot_anchors.change_order
        , snapshot_anchors.change_date
        , snapshot_anchors.snapshot_date
        , settings.setting
        , case settings.setting
            when 'budget' then cast(snapshot_anchors.budget as varchar)
            when 'start' then cast(snapshot_anchors.campaign_start as varchar)
            else cast(snapshot_anchors.campaign_end as varchar)
        end as setting_value
    from snapshot_anchors
    cross join (values ('budget'), ('start'), ('end')) as settings (setting)
) as anchor_settings
where setting_value is not null
group by course, campaign_name, change_order, change_date, setting
