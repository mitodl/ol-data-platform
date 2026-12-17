{#
  Each published catalog resource as MIT Learn's loaders store the fields its
  course-metadata document reads (LearningResourceMetadataDisplaySerializer), one row
  per resource. The ml location renders the document from this, its runs
  (integrations__learn__resource_metadata_runs), its program children
  (integrations__learn__resource_metadata_program_children) and its topics
  (integrations__learn__resource_metadata_topics).

  The ml location applies what needs Learn's Python or settings: description_rule
  names how Learn cleans the description, the MITx Online page sections become
  full_description as parse_full_description builds it, learn_path is joined to Learn's
  frontend URL, and an episode's raw duration is converted as iso8601_duration does.

  Learn's resource-level prices, availability and location are copied from its best
  run when it loads the resource; the ml location picks the best run when it renders.
#}

with offerors as (
    select * from {{ ref('stg__mitlearn__app__postgres__learning_resources_learningresourceofferor') }}
)

, platforms as (
    select * from {{ ref('stg__mitlearn__app__postgres__learning_resources_learningresourceplatform') }}
)

, channels as (
    select * from {{ ref('stg__mitlearn__app__postgres__channels_channel') }}
)

, channel_units as (
    select * from {{ ref('stg__mitlearn__app__postgres__channels_channelunitdetail') }}
)

, departments as (
    select * from {{ ref('learn_departments') }}
)

, resource_topics as (
    select * from {{ ref('integrations__learn__resource_metadata_topics') }}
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

, youtube_playlists as (
    select * from {{ ref('integrations__learn__youtube_playlists') }}
)

, youtube_playlist_videos as (
    select * from {{ ref('integrations__learn__youtube_playlist_videos') }}
)

, youtube_videos as (
    select * from {{ ref('integrations__learn__youtube_videos') }}
)

, climate_articles as (
    select * from {{ ref('integrations__learn__mit_climate_articles') }}
)

-- Learn's offeror channel_url reads the offeror's first unit channel by id, as in
-- integrations__learn__content_file_runs.
, offeror_channels as (
    select
        channel_units.learningresourceofferor_code
        , channels.channel_type
        , channels.channel_name
        , channels.channel_is_published
        , row_number() over (
            partition by channel_units.learningresourceofferor_code
            order by channel_units.channel_id nulls last
        ) as channel_rank
    from channel_units
    inner join channels on channel_units.channel_id = channels.channel_id
    where channel_units.learningresourceofferor_code is not null
)

-- A YouTube video's offeror is its playlist's (parse_offered_by). Videos of
-- create_videos = false playlists are OCW videos, built from OCW content files.
, youtube_video_offerors as (
    select
        youtube_playlist_videos.video_readable_id
        , min(youtube_playlists.offered_by) as offered_by_code
    from youtube_playlist_videos
    inner join youtube_playlists
        on youtube_playlist_videos.playlist_readable_id = youtube_playlists.readable_id
    where youtube_playlists.create_videos
    group by youtube_playlist_videos.video_readable_id
)

, resources as (
    select
        'mitxonline' as platform_code
        , readable_id
        , 'course' as resource_type
        , title
        , description
        , 'strip_tags' as description_rule
        , cast(null as varchar) as full_description
        , has_catalog_page
        , about as page_about
        , what_you_learn as page_what_you_learn
        , prerequisites as page_prerequisites
        , faqs as page_faqs
        , case when has_page then concat('/courses/', readable_id) end as learn_path
        , cast(null as varchar) as url
        , false as professional
        , certification
        , case
            when not certification then 'none'
            when lower(certification_type) = 'micromasters credential' then 'micromasters'
            else 'completion'
        end as certification_type
        , availability
        , {{ array_of(["'online'"]) }} as delivery
        , '' as location
        , 'mitx' as offered_by_code
        , cast(null as varchar) as offered_by_name_lookup
        , departments as department_names
        , {{ null_varchar_array() }} as department_ids
        , cast(null as varchar) as duration
    from mitxonline_courses
    where published

    union all

    select
        'mitxonline' as platform_code
        , readable_id
        , 'program' as resource_type
        , title
        , description
        , 'strip_tags' as description_rule
        , cast(null as varchar) as full_description
        , has_catalog_page
        , about as page_about
        , what_you_learn as page_what_you_learn
        , prerequisites as page_prerequisites
        , faqs as page_faqs
        , case
            when has_page and display_mode = 'course' then concat('/courses/p/', readable_id)
            when has_page then concat('/programs/', readable_id)
        end as learn_path
        , cast(null as varchar) as url
        , false as professional
        , certification
        , case
            when not certification then 'none'
            when lower(certification_type) = 'micromasters credential' then 'micromasters'
            else 'completion'
        end as certification_type
        , availability
        , {{ array_of(["'online'"]) }} as delivery
        , '' as location
        , 'mitx' as offered_by_code
        , cast(null as varchar) as offered_by_name_lookup
        , departments as department_names
        , {{ null_varchar_array() }} as department_ids
        , cast(null as varchar) as duration
    from mitxonline_programs
    where published

    union all

    select
        {{ xpro_platform_code('platform') }} as platform_code
        , readable_id
        , 'course' as resource_type
        , title
        , description
        , 'clean' as description_rule
        , cast(null as varchar) as full_description
        , false as has_catalog_page
        , cast(null as varchar) as page_about
        , cast(null as varchar) as page_what_you_learn
        , cast(null as varchar) as page_prerequisites
        , cast(null as varchar) as page_faqs
        , cast(null as varchar) as learn_path
        , url
        , true as professional
        , true as certification
        , 'professional' as certification_type
        , availability
        , {{ array_of([learn_delivery('format')]) }} as delivery
        , '' as location
        , 'xpro' as offered_by_code
        , cast(null as varchar) as offered_by_name_lookup
        , {{ null_varchar_array() }} as department_names
        , {{ null_varchar_array() }} as department_ids
        , cast(null as varchar) as duration
    from xpro_courses
    where published and {{ xpro_platform_code('platform') }} is not null

    union all

    select
        {{ xpro_platform_code('platform') }} as platform_code
        , readable_id
        , 'program' as resource_type
        , title
        , description
        , 'clean' as description_rule
        , cast(null as varchar) as full_description
        , false as has_catalog_page
        , cast(null as varchar) as page_about
        , cast(null as varchar) as page_what_you_learn
        , cast(null as varchar) as page_prerequisites
        , cast(null as varchar) as page_faqs
        , cast(null as varchar) as learn_path
        , url
        , true as professional
        , true as certification
        , 'professional' as certification_type
        , availability
        , {{ array_of([learn_delivery('format')]) }} as delivery
        , '' as location
        , 'xpro' as offered_by_code
        , cast(null as varchar) as offered_by_name_lookup
        , {{ null_varchar_array() }} as department_names
        , {{ null_varchar_array() }} as department_ids
        , cast(null as varchar) as duration
    from xpro_programs
    where published and {{ xpro_platform_code('platform') }} is not null

    -- OCW_OFFLINE_DELIVERY is not set in Learn's deployments, so OCW is online only
    union all

    select
        'ocw' as platform_code
        , readable_id
        , 'course' as resource_type
        , title
        , description
        , 'clean' as description_rule
        , cast(null as varchar) as full_description
        , false as has_catalog_page
        , cast(null as varchar) as page_about
        , cast(null as varchar) as page_what_you_learn
        , cast(null as varchar) as page_prerequisites
        , cast(null as varchar) as page_faqs
        , cast(null as varchar) as learn_path
        , url
        , false as professional
        , false as certification
        , 'none' as certification_type
        , 'anytime' as availability
        , {{ array_of(["'online'"]) }} as delivery
        , '' as location
        , 'ocw' as offered_by_code
        , cast(null as varchar) as offered_by_name_lookup
        , {{ null_varchar_array() }} as department_names
        , departments as department_ids
        , cast(null as varchar) as duration
    from ocw_courses

    -- The webhook's full_description is the description, not cleaned
    union all

    select
        'oll' as platform_code
        , readable_id
        , 'course' as resource_type
        , title
        , description
        , 'clean_with_links' as description_rule
        , description as full_description
        , false as has_catalog_page
        , cast(null as varchar) as page_about
        , cast(null as varchar) as page_what_you_learn
        , cast(null as varchar) as page_prerequisites
        , cast(null as varchar) as page_faqs
        , cast(null as varchar) as learn_path
        , url
        , false as professional
        , false as certification
        , 'none' as certification_type
        , 'anytime' as availability
        , {{ array_of(["'online'"]) }} as delivery
        , '' as location
        , offered_by as offered_by_code
        , cast(null as varchar) as offered_by_name_lookup
        , {{ null_varchar_array() }} as department_names
        , {{ null_varchar_array() }} as department_ids
        , cast(null as varchar) as duration
    from oll_courses
    where published

    union all

    select
        platform as platform_code
        , readable_id
        , 'course' as resource_type
        , title
        , description
        , 'clean' as description_rule
        , cast(null as varchar) as full_description
        , false as has_catalog_page
        , cast(null as varchar) as page_about
        , cast(null as varchar) as page_what_you_learn
        , cast(null as varchar) as page_prerequisites
        , cast(null as varchar) as page_faqs
        , cast(null as varchar) as learn_path
        , url
        , true as professional
        , true as certification
        , 'professional' as certification_type
        , 'dated' as availability
        , {{ array_of(['delivery']) }} as delivery
        , location
        , 'mitpe' as offered_by_code
        , cast(null as varchar) as offered_by_name_lookup
        , {{ null_varchar_array() }} as department_names
        , {{ null_varchar_array() }} as department_ids
        , cast(null as varchar) as duration
    from mitpe_courses

    union all

    select
        platform as platform_code
        , readable_id
        , 'program' as resource_type
        , title
        , description
        , 'clean' as description_rule
        , cast(null as varchar) as full_description
        , false as has_catalog_page
        , cast(null as varchar) as page_about
        , cast(null as varchar) as page_what_you_learn
        , cast(null as varchar) as page_prerequisites
        , cast(null as varchar) as page_faqs
        , cast(null as varchar) as learn_path
        , url
        , true as professional
        , true as certification
        , 'professional' as certification_type
        , 'dated' as availability
        , {{ array_of(['delivery']) }} as delivery
        , location
        , 'mitpe' as offered_by_code
        , cast(null as varchar) as offered_by_name_lookup
        , {{ null_varchar_array() }} as department_names
        , {{ null_varchar_array() }} as department_ids
        , cast(null as varchar) as duration
    from mitpe_programs

    -- Sloan sends no availability or location on the course; both come from the
    -- best run
    union all

    select
        platform as platform_code
        , readable_id
        , 'course' as resource_type
        , title
        , description
        , 'clean_with_links' as description_rule
        , cast(null as varchar) as full_description
        , false as has_catalog_page
        , cast(null as varchar) as page_about
        , cast(null as varchar) as page_what_you_learn
        , cast(null as varchar) as page_prerequisites
        , cast(null as varchar) as page_faqs
        , cast(null as varchar) as learn_path
        , url
        , professional
        , certification
        , certification_type
        , cast(null as varchar) as availability
        , delivery
        , '' as location
        , offered_by as offered_by_code
        , cast(null as varchar) as offered_by_name_lookup
        , {{ null_varchar_array() }} as department_names
        , {{ null_varchar_array() }} as department_ids
        , cast(null as varchar) as duration
    from see_courses
    where published

    -- A podcast's offeror is matched by name
    union all

    select
        'podcast' as platform_code
        , readable_id
        , 'podcast' as resource_type
        , title
        , description
        , 'clean_with_links' as description_rule
        , cast(null as varchar) as full_description
        , false as has_catalog_page
        , cast(null as varchar) as page_about
        , cast(null as varchar) as page_what_you_learn
        , cast(null as varchar) as page_prerequisites
        , cast(null as varchar) as page_faqs
        , cast(null as varchar) as learn_path
        , url
        , false as professional
        , false as certification
        , 'none' as certification_type
        , availability
        , {{ array_of(["'online'"]) }} as delivery
        , '' as location
        , cast(null as varchar) as offered_by_code
        , offered_by as offered_by_name_lookup
        , {{ null_varchar_array() }} as department_names
        , {{ null_varchar_array() }} as department_ids
        , cast(null as varchar) as duration
    from podcasts
    where published

    union all

    select
        'podcast' as platform_code
        , readable_id
        , 'podcast_episode' as resource_type
        , title
        , description
        , 'clean_with_links' as description_rule
        , cast(null as varchar) as full_description
        , false as has_catalog_page
        , cast(null as varchar) as page_about
        , cast(null as varchar) as page_what_you_learn
        , cast(null as varchar) as page_prerequisites
        , cast(null as varchar) as page_faqs
        , cast(null as varchar) as learn_path
        , url
        , false as professional
        , false as certification
        , 'none' as certification_type
        , availability
        , {{ array_of(["'online'"]) }} as delivery
        , '' as location
        , cast(null as varchar) as offered_by_code
        , offered_by as offered_by_name_lookup
        , {{ null_varchar_array() }} as department_names
        , {{ null_varchar_array() }} as department_ids
        , duration_raw as duration
    from podcast_episodes
    where published

    union all

    select
        'youtube' as platform_code
        , readable_id
        , 'video_playlist' as resource_type
        , title
        , cast(null as varchar) as description
        , 'none' as description_rule
        , cast(null as varchar) as full_description
        , false as has_catalog_page
        , cast(null as varchar) as page_about
        , cast(null as varchar) as page_what_you_learn
        , cast(null as varchar) as page_prerequisites
        , cast(null as varchar) as page_faqs
        , cast(null as varchar) as learn_path
        , url
        , false as professional
        , false as certification
        , 'none' as certification_type
        , availability
        , {{ array_of(["'online'"]) }} as delivery
        , '' as location
        , offered_by as offered_by_code
        , cast(null as varchar) as offered_by_name_lookup
        , {{ null_varchar_array() }} as department_names
        , {{ null_varchar_array() }} as department_ids
        , cast(null as varchar) as duration
    from youtube_playlists
    where published and create_videos

    union all

    select
        'youtube' as platform_code
        , youtube_videos.readable_id
        , 'video' as resource_type
        , youtube_videos.title
        , youtube_videos.description_raw as description
        , 'youtube' as description_rule
        , cast(null as varchar) as full_description
        , false as has_catalog_page
        , cast(null as varchar) as page_about
        , cast(null as varchar) as page_what_you_learn
        , cast(null as varchar) as page_prerequisites
        , cast(null as varchar) as page_faqs
        , cast(null as varchar) as learn_path
        , youtube_videos.url
        , false as professional
        , false as certification
        , 'none' as certification_type
        , youtube_videos.availability
        , {{ array_of(["'online'"]) }} as delivery
        , '' as location
        , youtube_video_offerors.offered_by_code
        , cast(null as varchar) as offered_by_name_lookup
        , {{ null_varchar_array() }} as department_names
        , {{ null_varchar_array() }} as department_ids
        , youtube_videos.duration
    from youtube_videos
    inner join youtube_video_offerors
        on youtube_videos.readable_id = youtube_video_offerors.video_readable_id
    where youtube_videos.published

    -- The webhook's full_description is the description, footnotes and byline, not
    -- cleaned
    union all

    select
        'climate' as platform_code
        , readable_id
        , 'document' as resource_type
        , title
        , description
        , 'clean_with_links' as description_rule
        , concat(
            coalesce(description, ''), {{ codepoint_char(10) }}, coalesce(footnotes, '')
            , {{ codepoint_char(10) }}, coalesce(byline, '')
        ) as full_description
        , false as has_catalog_page
        , cast(null as varchar) as page_about
        , cast(null as varchar) as page_what_you_learn
        , cast(null as varchar) as page_prerequisites
        , cast(null as varchar) as page_faqs
        , cast(null as varchar) as learn_path
        , url
        , false as professional
        , false as certification
        , 'none' as certification_type
        , cast(null as varchar) as availability
        , {{ array_of(["'online'"]) }} as delivery
        , '' as location
        , 'climate' as offered_by_code
        , cast(null as varchar) as offered_by_name_lookup
        , {{ null_varchar_array() }} as department_names
        , {{ null_varchar_array() }} as department_ids
        , cast(null as varchar) as duration
    from climate_articles
    where published
)

-- MITx Online names its departments and OCW numbers them; Learn keeps only the
-- departments it knows and shows each with its school
, resource_departments as (
    select
        resources.platform_code
        , resources.readable_id
        , resources.resource_type
        , array_agg(
            case
                when coalesce(departments.school_name, '') = '' then departments.department_name
                else concat(departments.department_name, ' (', departments.school_name, ')')
            end
        ) as departments
    from resources
    cross join unnest(resources.department_names) as resource_department (department_name)
    inner join departments on resource_department.department_name = departments.department_name
    group by resources.platform_code, resources.readable_id, resources.resource_type

    union all

    select
        resources.platform_code
        , resources.readable_id
        , resources.resource_type
        , array_agg(
            case
                when coalesce(departments.school_name, '') = '' then departments.department_name
                else concat(departments.department_name, ' (', departments.school_name, ')')
            end
        ) as departments
    from resources
    cross join unnest(resources.department_ids) as resource_department (department_id)
    inner join departments on resource_department.department_id = departments.department_id
    group by resources.platform_code, resources.readable_id, resources.resource_type
)

, topic_lists as (
    select
        platform_code
        , readable_id
        , resource_type
        , array_agg(topic_name) as topics
    from resource_topics
    group by platform_code, readable_id, resource_type
)

select
    resources.platform_code
    , resources.readable_id
    , resources.resource_type
    , resources.title
    , resources.description
    , resources.description_rule
    , resources.full_description
    , resources.has_catalog_page
    , resources.page_about
    , resources.page_what_you_learn
    , resources.page_prerequisites
    , resources.page_faqs
    , resources.learn_path
    , resources.url
    , resources.professional
    , resources.certification
    , resources.certification_type
    , resources.availability
    , resources.delivery
    , resources.location
    , resource_departments.departments
    , topic_lists.topics
    , resources.duration
    , platforms.learningresourceplatform_name as platform_name
    , offerors.learningresourceofferor_code as offered_by_code
    , offerors.learningresourceofferor_name as offered_by_name
    , offerors.learningresourceofferor_display_facet as offered_by_display_facet
    , offeror_channels.channel_type as offered_by_channel_type
    , offeror_channels.channel_name as offered_by_channel_name
    , offeror_channels.channel_is_published as offered_by_channel_is_published
from resources
left join resource_departments
    on
        resources.platform_code = resource_departments.platform_code
        and resources.readable_id = resource_departments.readable_id
        and resources.resource_type = resource_departments.resource_type
left join topic_lists
    on
        resources.platform_code = topic_lists.platform_code
        and resources.readable_id = topic_lists.readable_id
        and resources.resource_type = topic_lists.resource_type
left join platforms on resources.platform_code = platforms.learningresourceplatform_code
left join offerors
    on
        resources.offered_by_code = offerors.learningresourceofferor_code
        or resources.offered_by_name_lookup = offerors.learningresourceofferor_name
left join offeror_channels
    on
        offerors.learningresourceofferor_code = offeror_channels.learningresourceofferor_code
        and offeror_channels.channel_rank = 1
