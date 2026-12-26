{#
    Every block of each course's newest XML file in raw_table must reach the staging
    table. Galaxy's partitioned hash join silently dropped rows carrying the block XML,
    so this recounts the newest files without selecting the XML, and fails for each
    course whose count differs. A course whose newest file changed since the build is
    skipped, since the table read the earlier file. A course first loaded between the
    build and this test would fail it; the raw tables load once a day around 04:45 UTC,
    before the build.
#}
{% test keeps_every_newest_xml_block(model, raw_table) %}
{{ config(error_if='>0') }}

with expected as (
    select
        source_system
        , course_id
        , {{ cast_timestamp_to_iso8601('max(retrieved_at)') }} as retrieved_at
        , count(distinct xml_path) as block_count
    from (
        {{ newest_course_file_rows(source('ol_warehouse_raw_data', raw_table), extracted_at_column='retrieved_at') }}
    ) as newest_rows
    group by source_system, course_id
)

, built as (
    select
        coursestructure_xml_source_system
        , courserun_readable_id
        , max(coursestructure_xml_retrieved_at) as retrieved_at
        , count(*) as block_count
    from {{ model }}
    group by coursestructure_xml_source_system, courserun_readable_id
)

select
    expected.source_system
    , expected.course_id
    , expected.block_count as expected_block_count
    , built.block_count as built_block_count
from expected
left join built
    on expected.source_system = built.coursestructure_xml_source_system
    and expected.course_id = built.courserun_readable_id
where
    built.block_count is null
    or (
        coalesce(built.retrieved_at, '') = coalesce(expected.retrieved_at, '')
        and built.block_count != expected.block_count
    )

{% endtest %}
