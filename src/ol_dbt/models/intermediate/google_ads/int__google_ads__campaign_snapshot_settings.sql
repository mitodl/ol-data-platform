-- ad_opt_v2's snapshot_fixes: the history misses some settings (a budget set only at creation,
-- an extended end date), so each day's snapshot of a live Search campaign sets its budget,
-- start and end from just after the last setting change on or before that day. Snapshots
-- begin 2026-11-13, so a setting that changed and changed back before then stays as replayed.
-- A table of its own: inlined in int__google_ads__campaign_versions, it pushes that query past
-- Trino's stage limit.
with changes as (
    select
        course
        , campaign_name
        , change_order
        , {{ timestamptz_to_local_date('change_at', google_ads_default_time_zone()) }} as change_date
        , change_type
    from {{ ref('int__google_ads__campaign_changes') }}
    where course is not null
)

, live_snapshots as (
    select
        snapshots.snapshot_date
        , courses.course
        , names.latest_name as campaign_name
        , cast(snapshots.campaign_budget_amount as decimal(12, 2)) as daily_budget
        , {{ timestamptz_to_local_date('snapshots.campaign_start_at', google_ads_default_time_zone()) }}
        as campaign_start_date
        , {{ timestamptz_to_local_date('snapshots.campaign_end_at', google_ads_default_time_zone()) }}
        as campaign_end_date
    from {{ ref('stg__google_ads__api__campaign_snapshots') }} as snapshots
    inner join {{ ref('int__google_ads__campaign_courses') }} as courses
        on snapshots.account_id = courses.account_id and snapshots.campaign_id = courses.campaign_id
    inner join (
        select distinct account_id, campaign_id, latest_name
        from {{ ref('int__google_ads__campaign_names') }}
    ) as names
        on snapshots.account_id = names.account_id and snapshots.campaign_id = names.campaign_id
    where
        courses.course is not null
        and snapshots.campaign_status = 'ENABLED'
        and (
            snapshots.campaign_end_at is null
            or {{ timestamptz_to_local_date('snapshots.campaign_end_at', google_ads_default_time_zone()) }}
            >= snapshots.snapshot_date
        )
        and names.latest_name like '%Search%' and names.latest_name not like '%Experiment%'
)

-- A snapshot's anchor is the campaign's last setting change on or before its day, or its first
-- change of any kind when it has no setting change yet; a campaign with no change is skipped.
, snapshot_anchors as (
    select
        live_snapshots.course
        , live_snapshots.campaign_name
        , live_snapshots.snapshot_date
        , live_snapshots.daily_budget
        , live_snapshots.campaign_start_date
        , live_snapshots.campaign_end_date
        , coalesce(
            max(case when changes.change_type in ('budget', 'campaign_status', 'campaign_start', 'campaign_end')
                then changes.change_order end)
            , min(changes.change_order)
        ) as anchor_order
    from live_snapshots
    inner join changes
        on
            live_snapshots.course = changes.course
            and live_snapshots.campaign_name = changes.campaign_name
            and changes.change_date <= live_snapshots.snapshot_date
    group by
        live_snapshots.course
        , live_snapshots.campaign_name
        , live_snapshots.snapshot_date
        , live_snapshots.daily_budget
        , live_snapshots.campaign_start_date
        , live_snapshots.campaign_end_date
)

-- Each anchor's settings are its latest snapshot's: a later snapshot that differs again
-- replaces the earlier fix from the same point, as the replay's sort keeps the later one last.
, anchor_settings as (
    select
        snapshot_anchors.course
        , snapshot_anchors.campaign_name
        , snapshot_anchors.anchor_order
        , max(anchor_changes.change_date) as anchor_date
        , cast(max_by(snapshot_anchors.daily_budget, snapshot_anchors.snapshot_date) as varchar) as budget
        , cast(max_by(snapshot_anchors.campaign_start_date, snapshot_anchors.snapshot_date) as varchar)
        as campaign_start
        , cast(max_by(
            snapshot_anchors.campaign_end_date
            , case when snapshot_anchors.campaign_end_date is not null then snapshot_anchors.snapshot_date end
        ) as varchar) as campaign_end
    from snapshot_anchors
    inner join changes as anchor_changes
        on
            snapshot_anchors.course = anchor_changes.course
            and snapshot_anchors.anchor_order = anchor_changes.change_order
    group by snapshot_anchors.course, snapshot_anchors.campaign_name, snapshot_anchors.anchor_order
)

select
    course, campaign_name, anchor_order as change_order, anchor_date as change_date
    , 'budget' as setting, budget as setting_value
from anchor_settings
where budget is not null
union all
select
    course, campaign_name, anchor_order as change_order, anchor_date as change_date
    , 'start' as setting, campaign_start as setting_value
from anchor_settings
where campaign_start is not null
union all
select
    course, campaign_name, anchor_order as change_order, anchor_date as change_date
    , 'end' as setting, campaign_end as setting_value
from anchor_settings
where campaign_end is not null
