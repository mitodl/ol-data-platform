{#
  integrations__learn__podcasts
  Exposes MIT podcast channels for MIT Learn's ETL (warehouse pull).
  Contract: docs/learn_marts_contract.md
  Episodes live in integrations__learn__podcast_episodes, joined on readable_id.

  STALENESS: raw__podcast__rss__channels is loaded with write_disposition=
  "merge", so a podcast that stops loading keeps its last row. That happens for
  two reasons, which MIT Learn (it unpublishes only what is ABSENT from the rows
  it pulls) needs told apart: the podcast was removed from
  mitodl/open-podcast-data and should go, or its feed failed to fetch or parse
  (or its config file stopped parsing), and a transient failure must not
  unpublish a live podcast and all its episodes.

  raw__podcast__rss__feed_checks records, for every load, each config file it
  read and whether that feed loaded. A podcast is kept while a config file in
  the newest load names its feed, unless that config's last N checks all failed
  (var podcast_failed_checks_before_drop, default 7: a week of the daily
  04:00 UTC load). A config that can't be read keeps naming the feed
  it last named, so a broken YAML edit counts as a failing feed rather than a
  removal. Neither rule reads how long ago a load ran, so a loader outage of any
  length changes nothing.
#}

-- Feeds are matched on Learn's readable_id (the URL from its last "//") rather
-- than rss_url, so a config that only changes a feed's scheme is still the same
-- podcast: its old channel row stands in while the new URL has never loaded,
-- and the newer row wins once it has.
with channels as (
    select
        *
        , {{ regexp_replace_all('podcast_rss_url', "'^.*//'", "''") }} as feed_readable_id
        , {{ dlt_load_id_timestamp('podcast_dlt_load_id') }} as channel_loaded_at
    from {{ ref('stg__podcast__rss__channels') }}
)

, checks as (
    select
        podcast_config_file
        , podcast_rss_url
        , feed_check_outcome
        , {{ dlt_load_id_timestamp('feed_check_dlt_load_id') }} as checked_at
    from {{ ref('stg__podcast__rss__feed_checks') }}
)

, newest_check as (
    select max(checked_at) as checked_at from checks
)

-- The config files open-podcast-data holds now: the ones the newest load read.
, configured as (
    select distinct checks.podcast_config_file
    from checks
    inner join newest_check on checks.checked_at = newest_check.checked_at
)

-- The feed each config file names, as of the newest load that could read it.
, config_feeds as (
    select
        podcast_config_file
        , podcast_rss_url
    from (
        select
            podcast_config_file
            , podcast_rss_url
            , row_number() over (
                partition by podcast_config_file order by checked_at desc
            ) as recency
        from checks
        where podcast_rss_url is not null
    ) as named
    where recency = 1
)

, failing as (
    select podcast_config_file
    from (
        select
            podcast_config_file
            , feed_check_outcome
            , row_number() over (
                partition by podcast_config_file order by checked_at desc
            ) as recency
        from checks
    ) as recent
    where recency <= {{ var('podcast_failed_checks_before_drop', 7) }}
    group by podcast_config_file
    having
        count(*) = {{ var('podcast_failed_checks_before_drop', 7) }}
        and sum(case when feed_check_outcome = 'fetched' then 1 else 0 end) = 0
)

, current_feeds as (
    select distinct
        {{ regexp_replace_all('config_feeds.podcast_rss_url', "'^.*//'", "''") }} as feed_readable_id
    from configured
    inner join config_feeds
        on configured.podcast_config_file = config_feeds.podcast_config_file
    left join failing
        on configured.podcast_config_file = failing.podcast_config_file
    where failing.podcast_config_file is null
)

, current_channels as (
    select *
    from (
        select
            channels.*
            , row_number() over (
                partition by channels.feed_readable_id
                order by channels.channel_loaded_at desc
            ) as recency
        from channels
        inner join current_feeds
            on channels.feed_readable_id = current_feeds.feed_readable_id
    ) as matched
    where recency = 1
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
