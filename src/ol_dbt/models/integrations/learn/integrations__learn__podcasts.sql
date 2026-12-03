{#
  integrations__learn__podcasts
  Exposes MIT podcast channels for MIT Learn's ETL (warehouse pull).
  Contract: docs/learn_marts_contract.md
  Episodes live in integrations__learn__podcast_episodes, joined on readable_id.

  STALENESS: raw__podcast__rss__channels is loaded with write_disposition=
  "merge", so a podcast removed from mitodl/open-podcast-data is never deleted
  -- it is left un-upserted, and its _dlt_load_id stays behind at the last load
  that saw it. A plain full-table read would therefore keep delivering removed
  podcasts forever, and MIT Learn (which unpublishes only what is ABSENT from
  the rows it pulls) could never retire one.

  Rows are kept while the load that last saw them is less than
  {{ var('podcast_absence_grace_hours', 60) }} hours older than the newest
  podcast load, rather than only the newest load. The grace period exists
  because the dlt source SKIPS a feed it cannot fetch or parse: with a strict
  most-recent-load filter, one transient RSS outage would drop that podcast
  from the model and unpublish a live podcast and all its episodes. At the
  daily 04:00 UTC load, a podcast missing two loads in a row (48h) is kept and
  one missing three (72h) is dropped; 60h sits between them, so a few minutes
  of start-time jitter can't decide it. While the loader itself is stopped
  nothing ages out, because the window is measured from the newest load, not
  from now.

  The window is time, not a count of distinct load ids: the table holds only
  the load ids its rows still carry, so a row left behind would stay "two
  loads ago" until two more loads also left rows behind. The cost: on the
  first load after the loader was down 60h or more, a feed that fails that
  one time is dropped with no grace, since its row's load is as old as the
  outage. Telling those apart needs a record of the loads that ran, which
  raw doesn't have (dlt's _dlt_loads isn't in Glue).
#}

with channels as (
    select * from {{ ref('stg__podcast__rss__channels') }}
)

-- A dlt load id is the load's start time in epoch seconds. The episodes
-- view measures from this same instant (podcast_newest_load).
, newest_load as (
    select {{ podcast_newest_load() }} as loaded_at
)

, current_channels as (
    select channels.*
    from channels
    cross join newest_load
    where
        {{ dlt_load_id_timestamp('channels.podcast_dlt_load_id') }}
        > {{ dbt.dateadd('hour', -var('podcast_absence_grace_hours', 60), 'newest_load.loaded_at') }}
)

select
    -- MIT Learn derives a podcast's readable_id as rss_url.split("//")[-1]
    -- (learning_resources/etl/podcast.py:parse_readable_id_from_url), which
    -- keeps any trailing slash. The dlt source strips it, so recompute here
    -- from rss_url instead of reusing the raw readable_id -- otherwise the
    -- pull would create a second resource alongside the Celery ETL's.
    {{ regexp_replace_all('podcast_rss_url', "'^.*//'", "''") }} as readable_id
    , podcast_title                                          as title
    , podcast_description                                    as description
    , podcast_website                                        as url
    , podcast_image_url                                      as image_url
    , podcast_topics_raw                                     as topics
    , podcast_offered_by                                     as offered_by
    , podcast_rss_url                                        as rss_url
    , podcast_apple_podcasts_url                             as apple_podcasts_url
    , podcast_google_podcasts_url                            as google_podcasts_url
    -- The RSS <lastBuildDate> is RFC 2822, which Trino cannot parse without a
    -- format string that varies by feed; current_timestamp is the same
    -- conservative fallback mitpe/oll use.
    , {{ cast_timestamp_to_iso8601(current_timestamptz()) }} as last_modified
    , 'podcast'                                              as etl_source
    , 'podcast'                                              as platform
    , 'podcast'                                              as resource_type
    , 'anytime'                                              as availability
    , true                                                   as published
from current_channels
where podcast_rss_url is not null and podcast_title is not null
