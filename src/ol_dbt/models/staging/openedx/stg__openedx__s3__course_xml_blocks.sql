{# Galaxy's partitioned hash join drops rows that carry the block XML: the
   production build of 2026-12-24 was short by 44,696 blocks. Broadcasting the
   newest-file pick (one row per course) keeps the XML out of that join. The
   keeps_every_newest_xml_block test checks the result. #}
{{ config(pre_hook="{{ trino_session_property('join_distribution_type', 'BROADCAST') }}") }}
{# static_assets_version is newer than the raw table: dlt adds the column on the first load
   of a file the archive asset wrote after it began recording the bundle version. #}
{% set static_assets_version_exists = relation_has_column(
    source("ol_warehouse_raw_data", "raw__openedx__s3__course_xml_blocks"), "static_assets_version"
) %}
with
    source as (
        {{
            newest_course_file_rows(
                source("ol_warehouse_raw_data", "raw__openedx__s3__course_xml_blocks"), extracted_at_column="retrieved_at"
            )
        }}
    )

    {{
        deduplicate_raw_table(
            raw_table="raw__openedx__s3__course_xml_blocks",
            partition_columns="source_system, course_id, xml_path",
        )
    }},
    cleaned as (
        select
            course_id as courserun_readable_id,
            source_system as coursestructure_xml_source_system,
            -- The block's id is its file's path below <root>/<block_type>/, which is what
            -- the parent's pointer and the course structure API name it by. The parser
            -- takes the url_name attribute first, and a library_content child keeps the
            -- url_name of the library problem it was copied from, so several children of
            -- one course can share it; keyed on that, the deduplication above kept one and
            -- dropped the rest. Open edX exports a ':' in a url_name as a directory
            -- (name_to_pathname), so PP1/P4_Q3a.xml is the block PP1:P4_Q3a. The root
            -- course.xml, the pointer to course/<url_name>.xml, has no block directory and
            -- takes its file name, course, as MIT Learn's ContentFile key does. Its
            -- url_name would collide with the course block it points at.
            coalesce(
                replace({{ regexp_extract_or_null("xml_path", "'^[^/]+/[^/]+/(.+)\\.xml$'", 1) }}, '/', ':'),
                {{ regexp_extract_or_null("xml_path", "'^[^/]+/([^/]+)\\.xml$'", 1) }}
            ) as coursestructure_xml_block_id,
            block_type as coursestructure_xml_block_type,
            block_display_name as coursestructure_xml_block_display_name,
            xml_attributes as coursestructure_xml_block_attributes,
            xml_path as coursestructure_xml_block_path,
            raw_xml as coursestructure_xml_raw_xml,
            edx_video_id as video_edx_id,
            cast(nullif(trim(duration), '') as decimal(38, 4)) as video_duration,
            max_attempts as problem_max_attempts,
            weight as problem_weight,
            markdown as problem_markdown,
            {{ cast_timestamp_to_iso8601("retrieved_at") }} as coursestructure_xml_retrieved_at,
            -- The file is named for the SHA-256 of the export it was parsed from.
            replace(
                {{ element_at_array("split(_source_file, '/')", array_length("split(_source_file, '/')")) }},
                '.json',
                ''
            ) as coursestructure_xml_archive_version,
            -- The data_version of the static asset bundle written from the same
            -- export, which the document and transcript text record too.
            {{ "static_assets_version" if static_assets_version_exists else "cast(null as varchar)" }}
            as coursestructure_xml_static_assets_version
        from most_recent_source
    )

select *
from cleaned
