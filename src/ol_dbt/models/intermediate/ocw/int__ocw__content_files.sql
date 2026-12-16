{#
  One row per page and resource of a live OCW course, from the data.json files
  in the OCW live bucket, with the fields MIT Learn's OCW ETL derives from them
  (transform_page, transform_contentfile and transform_contentfile_legacy in
  learning_resources/etl/ocw.py).

  A resource's text comes from one file: for a video, its transcript, else its
  file. A video's transcript (get_video_transcript_path) is the first English
  entry of video_files.video_transcript_resources that names a file, else the
  first entry that names a file, else video_files.video_transcript_file.
  Staging has a transcript row for every transcript file a video names, by its
  place in that list (none for the single file), and the chosen one gives the
  text. A course loaded before transcript rows existed has its chosen
  transcript's text on the resource row, which is read when there is no
  transcript row.

  Every page and resource is kept. What Learn drops is flagged, and
  integrations__learn__ocw_content_files applies the drops:
    has_text_file          false for a resource whose text file is not a path
                           in the bucket (none, or a URL elsewhere)
    transcript_unreadable  a video whose transcript list Learn's Python raises
                           on: an entry that is not an object, a language that
                           is not a string, or a chosen file that is not a
                           string. Its text file is unknown, so it has none.
    is_3play_artifact      a 3Play Media caption or PDF transcript published as
                           a resource of its own
    extraction_status      missing for a resource whose file is not in the bucket
  courserun_readable_id is null for a course with neither legacy_uid nor
  site_uid, which Learn skips.

  Not reproduced: Learn passes a resource's description through nh3 with an
  allowlist of tags. The description here is the HTML OCW published.
#}

{% set ocw_base_url = 'https://ocw.mit.edu/' %}
{% set extension_pattern = "'\\.[^./]+$'" %}

with content as (
    select * from {{ ref('stg__ocw__s3__course_content') }}
)

, courses as (
    select
        course_slug
        , courserun_readable_id
    from {{ ref('int__ocw__live_courses') }}
)

, pages as (
    select
        course_slug
        , coursecontent_s3_key
        , 'page' as content_type
        , coursecontent_title as title
        , coursecontent_description as description
        , coursecontent_body as content
        , cast(null as varchar) as file_type
        , cast(null as varchar) as file_extension
        , cast(null as varchar) as image_src
        , cast(null as varchar) as youtube_id
        , cast(null as varchar) as transcript_language
        , coursecontent_learning_resource_types as content_tags
        , cast(null as varchar) as extraction_status
        , cast(null as varchar) as text_file_path
        , cast(null as boolean) as has_text_file
        , false as transcript_unreadable
        , false as is_3play_artifact
        , coursecontent_retrieved_on as retrieved_on
    from content
    where coursecontent_kind = 'page'
)

, resources as (
    select
        *
        -- data.json written before resourcetype existed names it resource_type.
        , coalesce(coursecontent_resource_type, '') != '' as is_current_format
        , coalesce(nullif(coursecontent_resource_type, ''), coursecontent_legacy_resource_type, '') = 'Video'
            as is_video
        -- Learn raises on a video_transcript_resources that is neither empty nor
        -- a list.
        , coalesce(coursecontent_video_transcript_resources, 'null') not in ('null', '""', '{}', 'false', '0')
        and {{ try_parse_json_array('coursecontent_video_transcript_resources') }} is null
            as has_unreadable_transcripts
        , {{ try_parse_json_array('coursecontent_video_transcript_resources') }} as video_transcript_entries
    from content
    where coursecontent_kind = 'resource'
)

, transcript_texts as (
    select
        coursecontent_s3_key
        , coursecontent_transcript_index
        , coursecontent_transcript_language
        , coursecontent_text
        , coursecontent_text_extraction_status
    from content
    where coursecontent_kind = 'transcript'
)

-- One row per entry of a video's video_transcript_resources, with the JSON text
-- of its file and language.
, transcript_entries as (
    select
        resources.coursecontent_s3_key
        , transcript.idx
        , coalesce({{ json_is_object('transcript.element') }}, false) as is_object
        , {{ json_array_string('transcript.element', "'$.file'") }} as file_json
        , {{ json_array_string('transcript.element', "'$.language'") }} as language_json
        , {{ json_extract_scalar('transcript.element', "'$.file'") }} as transcript_file
        , {{ json_extract_scalar('transcript.element', "'$.language'") }} as transcript_language
    from resources
    cross join {{ unnest_with_ordinality(
        'resources.video_transcript_entries'
        , 'transcript'
        , 'element'
        , 'idx'
    ) }}  -- noqa: PRS
    where
        resources.is_video
        and resources.is_current_format
)

-- Learn tests the file and language the way Python does: null, false, 0, "",
-- [] and {} are false.
, transcript_flags as (
    select
        *
        , coalesce(
            file_json not in ('null', 'false', '""', '[]', '{}')
            and coalesce({{ try_cast('file_json', 'double') }}, 1) != 0
            , false
        ) as names_file
        , coalesce(
            language_json not in ('null', 'false', '""', '[]', '{}')
            and coalesce({{ try_cast('language_json', 'double') }}, 1) != 0
            , false
        ) as names_language
    from transcript_entries
)

-- The entries that name a file, ranked the way Learn picks one.
, transcript_resources as (
    select
        coursecontent_s3_key
        , idx as transcript_index
        , transcript_file
        , substr(file_json, 1, 1) = '"' as is_file_string
        , row_number() over (
            partition by coursecontent_s3_key
            order by
                case when lower(coalesce(transcript_language, '')) like 'en%' then 0 else 1 end nulls last
                , idx nulls last
        ) as transcript_rank
    from transcript_flags
    where names_file
)

-- Learn calls .get on every entry and .lower on the language of every entry
-- that names a file, so an entry that is not an object or a language that is
-- not a string raises.
, unreadable_transcript_entries as (
    select distinct coursecontent_s3_key
    from transcript_flags
    where
        not is_object
        or (names_file and names_language and substr(language_json, 1, 1) != '"')
)

, resource_transcripts as (
    select
        resources.*
        , transcript_resources.transcript_index
        , transcript_resources.transcript_file
        , coalesce(
            resources.is_video
            and resources.is_current_format
            and (
                resources.has_unreadable_transcripts
                or unreadable_transcript_entries.coursecontent_s3_key is not null
                -- Learn's .lstrip raises on a chosen file that is not a string.
                or not coalesce(transcript_resources.is_file_string, true)
            )
            , false
        ) as transcript_unreadable
    from resources
    left join transcript_resources
        on
            resources.coursecontent_s3_key = transcript_resources.coursecontent_s3_key
            and transcript_resources.transcript_rank = 1
    left join unreadable_transcript_entries
        on resources.coursecontent_s3_key = unreadable_transcript_entries.coursecontent_s3_key
)

, resource_files as (
    select
        resource_transcripts.*
        , case
            when resource_transcripts.transcript_unreadable then null
            -- Learn strips the leading slashes of a path from the list.
            when resource_transcripts.transcript_file is not null
                then {{ regexp_replace_all('resource_transcripts.transcript_file', "'^/+'", "''") }}
            when resource_transcripts.is_video and resource_transcripts.is_current_format
                then resource_transcripts.coursecontent_video_transcript_file
            when resource_transcripts.is_video then resource_transcripts.coursecontent_legacy_transcript_file
            else resource_transcripts.coursecontent_file
        end as text_file_path
        , case
            when resource_transcripts.is_video
                then
                    coalesce(
                        nullif(resource_transcripts.coursecontent_file, '')
                        , nullif(resource_transcripts.coursecontent_video_archive_url, '')
                        , ''
                    )
            else coalesce(resource_transcripts.coursecontent_file, '')
        end as extension_path
        -- A video's chosen transcript, or for a course loaded before transcript
        -- rows existed, the resource row's text.
        , coalesce(
            transcript_texts.coursecontent_text_extraction_status
            , resource_transcripts.coursecontent_text_extraction_status
        ) as text_extraction_status
        , coalesce(transcript_texts.coursecontent_text, resource_transcripts.coursecontent_text) as text_content
        , transcript_texts.coursecontent_transcript_language as text_transcript_language
    from resource_transcripts
    -- The list entry chosen, else the single file, which has no place in the list.
    left join transcript_texts
        on
            resource_transcripts.is_video
            and not resource_transcripts.transcript_unreadable
            and resource_transcripts.coursecontent_s3_key = transcript_texts.coursecontent_s3_key
            and coalesce(resource_transcripts.transcript_index, 0)
            = coalesce(transcript_texts.coursecontent_transcript_index, 0)
)

, resource_content_files as (
    select
        course_slug
        , coursecontent_s3_key
        , case
            when is_video then 'video'
            when coursecontent_file_type like 'video/%' then 'video'
            when coursecontent_file_type = 'application/pdf' then 'pdf'
            else 'file'
        end as content_type
        , coursecontent_title as title
        , case
            when is_current_format then coalesce(coursecontent_body, '')
            else coursecontent_description
        end as description
        , case when text_extraction_status = 'extracted' then text_content end as content
        , coursecontent_file_type as file_type
        , coalesce({{ regexp_extract_or_null('extension_path', extension_pattern) }}, '') as file_extension
        , case
            when not is_video then null
            when not is_current_format then nullif(coursecontent_legacy_thumbnail_file, '')
            when coalesce(coursecontent_video_youtube_id, '') != ''
                then {{ dbt.concat(["'https://i.ytimg.com/vi/'", "coursecontent_video_youtube_id", "'/hqdefault.jpg'"]) }}
        end as image_src
        , case
            when is_video and is_current_format then nullif(coursecontent_video_youtube_id, '')
        end as youtube_id
        , nullif(text_transcript_language, '') as transcript_language
        , coursecontent_learning_resource_types as content_tags
        , text_extraction_status as extraction_status
        , text_file_path
        -- Learn's test: the path is split on "courses" to make the key it reads.
        , coalesce(text_file_path, '') like '%courses%' as has_text_file
        , transcript_unreadable
        , coalesce(coursecontent_title, '') in ('3play caption file', '3play pdf file') as is_3play_artifact
        , coursecontent_retrieved_on as retrieved_on
    from resource_files
)

, content_files as (
    select * from pages
    union all
    select * from resource_content_files
)

select
    courses.courserun_readable_id
    , content_files.course_slug
    -- The directory holding data.json, with its trailing slash.
    , substr(content_files.coursecontent_s3_key, 1, {{ char_length('content_files.coursecontent_s3_key') }} - length('data.json'))
        as content_file_key
    , content_files.content_type
    , content_files.title
    , content_files.description
    , {{ dbt.concat([
        "'" ~ ocw_base_url ~ "'"
        , "substr(content_files.coursecontent_s3_key, 1, " ~ char_length('content_files.coursecontent_s3_key') ~ " - length('data.json'))"
    ]) }} as url
    , content_files.content
    , content_files.file_type
    , content_files.file_extension
    , content_files.image_src
    , content_files.youtube_id
    , content_files.transcript_language
    , content_files.content_tags
    , content_files.extraction_status
    , content_files.text_file_path
    , content_files.has_text_file
    , content_files.transcript_unreadable
    , content_files.is_3play_artifact
    , content_files.retrieved_on
from content_files
inner join courses
    on content_files.course_slug = courses.course_slug
