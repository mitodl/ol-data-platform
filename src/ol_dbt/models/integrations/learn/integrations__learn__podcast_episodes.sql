{#
  integrations__learn__podcast_episodes
  Exposes MIT podcast episodes for MIT Learn's ETL (warehouse pull).
  Contract: docs/learn_marts_contract.md
  Joined to integrations__learn__podcasts on podcast_readable_id = readable_id.

  STALENESS: same merge-load problem as integrations__learn__podcasts, and the
  same fix. An episode dropped from a feed is left un-upserted rather than
  deleted, so without filtering it would be redelivered forever and MIT Learn
  could never retire it. Episodes are filtered on their OWN load recency, not
  their channel's: a feed can drop a single old episode while the channel
  itself keeps being refreshed every day.

  Channel attributes come from integrations__learn__podcasts rather than from
  stg__podcast__rss__channels, and that is deliberate. Joining the filtered
  episodes to the UNFILTERED staging table would let an episode still inside
  its grace window attach to a channel that had already aged out of the
  podcasts model -- producing rows whose podcast_readable_id matches no
  podcast in that model. The two tables also rank recency over independent _dlt_load_id universes, so
  "3 loads ago" does not necessarily mean the same instant in each. Reading the
  parent from the podcasts model makes referential integrity structural instead
  of coincidental -- an episode can only exist here if its podcast ships.
#}

with episodes as (
    select * from {{ ref('stg__podcast__rss__episodes') }}
)

, podcasts as (
    select * from {{ ref('integrations__learn__podcasts') }}
)

-- rank 1 = most recent load; see integrations__learn__podcasts for why a
-- grace window is used instead of "most recent load only".
, loads as (
    select
        episode_dlt_load_id
        , row_number() over (order by episode_dlt_load_id desc) as loads_ago
    from (select distinct episode_dlt_load_id from episodes) as episode_loads
)

-- MIT Learn's PodcastEpisode needs an audio file, so items without one, which
-- raw keeps, stop here.
, current_episodes as (
    select episodes.*
    from episodes
    inner join loads on episodes.episode_dlt_load_id = loads.episode_dlt_load_id
    where
        loads.loads_ago <= {{ var('podcast_absence_grace_loads', 3) }}
        and episodes.episode_audio_url is not null
)

, learn_episodes as (
select
    -- MIT Learn's readable_id (learning_resources/etl/podcast.py,
    -- transform_episode): the <guid>, else the link or audio URL with the scheme
    -- stripped. Raw keys an episode on its feed and guid instead, because a guid
    -- is unique only within its feed.
    coalesce(
        nullif(current_episodes.episode_guid, '')
        , {{ regexp_replace_all(
            "coalesce(nullif(current_episodes.episode_link, ''), current_episodes.episode_audio_url)",
            "'^.*//'",
            "''"
        ) }}
    )                                                        as readable_id
    , podcasts.readable_id                                   as podcast_readable_id
    , current_episodes.episode_title                         as title
    , current_episodes.episode_description                   as description
    , current_episodes.episode_url                           as url
    , current_episodes.episode_audio_url                     as audio_url
    , current_episodes.episode_link                          as episode_link
    , current_episodes.episode_image_url                     as image_url
    -- Free-form itunes:duration text; MIT Learn normalizes it to ISO-8601
    -- with learning_resources/etl/utils.py:iso8601_duration.
    , current_episodes.episode_duration_raw                  as duration_raw
    -- RFC 2822 <pubDate>; MIT Learn parses it into last_modified.
    , current_episodes.episode_published_on_raw              as published_on_raw
    -- The <item> XML; MIT Learn reads <podcast:transcript> tags back out of it.
    , current_episodes.episode_rss                           as rss
    -- Topics and offered_by are inherited from the parent podcast, matching
    -- transform_episode() in learning_resources/etl/podcast.py.
    , podcasts.topics                                        as topics
    , podcasts.offered_by                                    as offered_by
    , 'podcast'                                              as etl_source
    , 'podcast'                                              as platform
    , 'podcast_episode'                                      as resource_type
    , 'anytime'                                              as availability
    , true                                                   as published
from current_episodes
-- The episode carries its channel's feed URL, so the parent is resolved the
-- same way integrations__learn__podcasts derives its own readable_id, keeping
-- the two in lockstep by construction.
inner join podcasts
    on {{ regexp_replace_all('current_episodes.podcast_rss_url', "'^.*//'", "''") }}
    = podcasts.readable_id
)

-- Raw keeps the same guid in two feeds as two episodes, but Learn keys an
-- episode on readable_id alone, so one row per id is delivered: the one whose
-- podcast's readable_id sorts first. Learn's own ETL kept whichever feed it
-- processed last.
, first_podcast as (
    select
        readable_id
        , min(podcast_readable_id) as podcast_readable_id
    from learn_episodes
    group by readable_id
)

select learn_episodes.*
from learn_episodes
inner join first_podcast
    on
        learn_episodes.readable_id = first_podcast.readable_id
        and learn_episodes.podcast_readable_id = first_podcast.podcast_readable_id
