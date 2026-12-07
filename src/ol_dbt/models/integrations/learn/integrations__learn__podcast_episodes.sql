{#
  integrations__learn__podcast_episodes
  Exposes MIT podcast episodes for MIT Learn's ETL (warehouse pull).
  Contract: docs/learn_marts_contract.md
  Joined to integrations__learn__podcasts on podcast_readable_id = readable_id.

  STALENESS: the episodes table is merge-loaded too, so an episode a feed
  drops keeps its last row, and without filtering it would be redelivered
  forever and MIT Learn could never retire it. A feed that loads upserts every
  episode it lists, all with that load's id, so an episode is current when it
  carries the newest load id among its own feed's episodes. A feed that fails to
  load updates none of its episodes and so keeps them all, and a feed removed
  from the config loses them through the join to integrations__learn__podcasts.
  A feed that loads but lists no item with audio updates none that this model
  reads, so its old episodes stay until it lists one again: an empty response
  is treated like a failure rather than as every episode being withdrawn.

  Channel attributes come from integrations__learn__podcasts rather than from
  stg__podcast__rss__channels, and that is deliberate. Joining to the
  UNFILTERED staging table would deliver the episodes of a podcast that model
  had dropped, producing rows whose podcast_readable_id matches no podcast in
  it. Reading the parent from the podcasts model makes referential integrity
  structural instead of coincidental -- an episode can only exist here if its
  podcast ships.
#}

-- MIT Learn's PodcastEpisode needs an audio file, so items without one, which
-- raw keeps, stop here, before the newest load is measured: a load whose items
-- all lack audio then counts as no load, rather than retiring every playable
-- episode and replacing them with none.
with episodes as (
    select
        *
        , {{ regexp_replace_all('podcast_rss_url', "'^.*//'", "''") }} as feed_readable_id
        , {{ dlt_load_id_timestamp('episode_dlt_load_id') }} as episode_loaded_at
    from {{ ref('stg__podcast__rss__episodes') }}
    where episode_audio_url is not null
)

, podcasts as (
    select * from {{ ref('integrations__learn__podcasts') }}
)

-- The newest load that upserted any of a feed's playable episodes. Keyed like
-- the podcasts model, on Learn's readable_id, so the episodes of a feed whose
-- config changed only its scheme are retired once the new URL loads.
, feed_loads as (
    select
        feed_readable_id
        , max(episode_loaded_at) as feed_loaded_at
    from episodes
    group by feed_readable_id
)

, current_episodes as (
    select episodes.*
    from episodes
    inner join feed_loads
        on
            episodes.feed_readable_id = feed_loads.feed_readable_id
            and episodes.episode_loaded_at = feed_loads.feed_loaded_at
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
    on current_episodes.feed_readable_id = podcasts.readable_id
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
