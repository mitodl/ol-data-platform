{#
  The MIT Learn topics of each catalog resource, as Learn's loaders store them and its
  metadata document lists them: one row per resource and topic.

  A source's own topic name resolves through the offeror's explicit mappings when it has
  any (transform_topics, for MITx Online, xPRO and OCW's own topics), otherwise to the
  MIT Learn topic of the same name; a name that resolves to nothing is dropped
  (load_topics). Learn then adds every ancestor of each topic
  (add_parent_topics_to_learning_resource); the taxonomy is two levels deep, so that is
  the parent. Sources whose view already holds MIT Learn names (Sloan, Climate) resolve
  by name only.

  Reads the topic seeds rather than int__learn__offeror_topic_lookup so it builds in QA,
  like integrations__learn__mit_climate_articles.

  YouTube videos and playlists have none: Learn picks their topics by similarity in its
  own vector store, which the platform does not reproduce.
#}

with topics as (
    select * from {{ ref('learn_topics') }}
)

, mappings as (
    select * from {{ ref('learn_topic_offeror_mappings') }}
)

, mitxonline_courses as (
    select * from {{ ref('integrations__learn__mitxonline_courses') }}
)

, mitxonline_programs as (
    select * from {{ ref('integrations__learn__mitxonline_programs') }}
)

, xpro_courses as (
    select * from {{ ref('integrations__learn__xpro_courses') }}
)

, xpro_programs as (
    select * from {{ ref('integrations__learn__xpro_programs') }}
)

, ocw_courses as (
    select * from {{ ref('integrations__learn__ocw_courses') }}
)

, oll_courses as (
    select * from {{ ref('integrations__learn__oll_courses') }}
)

, mitpe_courses as (
    select * from {{ ref('integrations__learn__mitpe_courses') }}
)

, mitpe_programs as (
    select * from {{ ref('integrations__learn__mitpe_programs') }}
)

, see_courses as (
    select * from {{ ref('integrations__learn__see_courses') }}
)

, podcasts as (
    select * from {{ ref('integrations__learn__podcasts') }}
)

, podcast_episodes as (
    select * from {{ ref('integrations__learn__podcast_episodes') }}
)

, climate_articles as (
    select * from {{ ref('integrations__learn__mit_climate_articles') }}
)

-- Each resource's topic names as its source gives them, with the offeror whose
-- mappings apply (null where Learn applies none).
, source_topic_names as (
    select
        'mitxonline' as platform_code
        , mitxonline_courses.readable_id
        , 'course' as resource_type
        , 'mitx' as offeror_code
        , source_topic.topic_name
    from mitxonline_courses
    cross join unnest(mitxonline_courses.topics) as source_topic (topic_name)

    union all

    select
        'mitxonline' as platform_code
        , mitxonline_programs.readable_id
        , 'program' as resource_type
        , 'mitx' as offeror_code
        , source_topic.topic_name
    from mitxonline_programs
    cross join unnest(mitxonline_programs.topics) as source_topic (topic_name)

    -- xPRO names a child topic 'Parent:Child'; Learn keeps the part after the colon.
    union all

    select
        {{ xpro_platform_code('xpro_courses.platform') }} as platform_code
        , xpro_courses.readable_id
        , 'course' as resource_type
        , 'xpro' as offeror_code
        , trim(regexp_replace(source_topic.topic_name, '^.*:', '')) as topic_name
    from xpro_courses
    cross join unnest(xpro_courses.topics) as source_topic (topic_name)

    union all

    select
        {{ xpro_platform_code('xpro_programs.platform') }} as platform_code
        , xpro_programs.readable_id
        , 'program' as resource_type
        , 'xpro' as offeror_code
        , trim(regexp_replace(source_topic.topic_name, '^.*:', '')) as topic_name
    from xpro_programs
    cross join unnest(xpro_programs.topics) as source_topic (topic_name)

    -- An OCW course's own MIT Learn topics, else its OCW topics through OCW's mappings.
    union all

    select
        'ocw' as platform_code
        , ocw_courses.readable_id
        , 'course' as resource_type
        , cast(null as varchar) as offeror_code
        , source_topic.topic_name
    from ocw_courses
    cross join unnest(ocw_courses.topics) as source_topic (topic_name)

    union all

    select
        'ocw' as platform_code
        , ocw_courses.readable_id
        , 'course' as resource_type
        , 'ocw' as offeror_code
        , source_topic.topic_name
    from ocw_courses
    cross join unnest(ocw_courses.ocw_topics) as source_topic (topic_name)
    where coalesce({{ array_length('ocw_courses.topics') }}, 0) = 0

    union all

    select
        'oll' as platform_code
        , oll_courses.readable_id
        , 'course' as resource_type
        , cast(null as varchar) as offeror_code
        , source_topic.topic_name
    from oll_courses
    cross join unnest(oll_courses.topics) as source_topic (topic_name)

    union all

    select
        'mitpe' as platform_code
        , mitpe_courses.readable_id
        , 'course' as resource_type
        , cast(null as varchar) as offeror_code
        , source_topic.topic_name
    from mitpe_courses
    cross join unnest(mitpe_courses.topics) as source_topic (topic_name)

    union all

    select
        'mitpe' as platform_code
        , mitpe_programs.readable_id
        , 'program' as resource_type
        , cast(null as varchar) as offeror_code
        , source_topic.topic_name
    from mitpe_programs
    cross join unnest(mitpe_programs.topics) as source_topic (topic_name)

    union all

    select
        'see' as platform_code
        , see_courses.readable_id
        , 'course' as resource_type
        , cast(null as varchar) as offeror_code
        , source_topic.topic_name
    from see_courses
    cross join unnest(see_courses.topics) as source_topic (topic_name)

    -- A podcast's topics are a comma-separated string; an episode has its podcast's.
    union all

    select
        'podcast' as platform_code
        , podcasts.readable_id
        , 'podcast' as resource_type
        , cast(null as varchar) as offeror_code
        , trim(source_topic.topic_name) as topic_name
    from podcasts
    cross join unnest(split(podcasts.topics, ',')) as source_topic (topic_name)

    union all

    select
        'podcast' as platform_code
        , podcast_episodes.readable_id
        , 'podcast_episode' as resource_type
        , cast(null as varchar) as offeror_code
        , trim(source_topic.topic_name) as topic_name
    from podcast_episodes
    cross join unnest(split(podcast_episodes.topics, ',')) as source_topic (topic_name)

    union all

    select
        'climate' as platform_code
        , climate_articles.readable_id
        , 'document' as resource_type
        , cast(null as varchar) as offeror_code
        , source_topic.topic_name
    from climate_articles
    cross join unnest(climate_articles.topics) as source_topic (topic_name)
)

, mapped_topics as (
    select
        source_topic_names.platform_code
        , source_topic_names.readable_id
        , source_topic_names.resource_type
        , topics.topic_name
        , topics.parent_topic_uuid
    from source_topic_names
    inner join mappings
        on
            source_topic_names.offeror_code = mappings.offeror_code
            and source_topic_names.topic_name = mappings.offeror_topic_name
    inner join topics on mappings.topic_uuid = topics.topic_uuid
)

, named_topics as (
    select
        source_topic_names.platform_code
        , source_topic_names.readable_id
        , source_topic_names.resource_type
        , topics.topic_name
        , topics.parent_topic_uuid
    from source_topic_names
    inner join topics on source_topic_names.topic_name = topics.topic_name
    where not exists (
        select 1
        from mappings
        where
            mappings.offeror_code = source_topic_names.offeror_code
            and mappings.offeror_topic_name = source_topic_names.topic_name
    )
)

, resolved_topics as (
    select * from mapped_topics
    union all
    select * from named_topics
)

, resource_topics as (
    select
        platform_code
        , readable_id
        , resource_type
        , topic_name
    from resolved_topics

    union all

    select
        resolved_topics.platform_code
        , resolved_topics.readable_id
        , resolved_topics.resource_type
        , parent_topics.topic_name
    from resolved_topics
    inner join topics as parent_topics on resolved_topics.parent_topic_uuid = parent_topics.topic_uuid
)

select distinct
    platform_code
    , readable_id
    , resource_type
    , topic_name
from resource_topics
where platform_code is not null
