{{ config(
    error_if='>0',
    meta={'dagster': {'ref': {'name': 'stg__openedx__s3__course_text_snapshots'}}},
) }}
-- Every row of each course's newest text snapshot must reach the staging table.
-- Galaxy's partitioned hash join silently dropped whole pages of rows carrying the
-- extracted text, so this recounts the newest files without selecting the text. A
-- course whose newest file changed since the build is skipped, since the table read
-- the earlier file. A course first loaded between the build and this test would
-- fail it; the raw tables load once a day around 04:45 UTC, well before the build.
{% set snapshots = [
    ('document', source('ol_warehouse_raw_data', 'raw__openedx__s3__course_document_text')),
    ('transcript', source('ol_warehouse_raw_data', 'raw__openedx__s3__course_transcript_text')),
] %}

with expected as (
    {% for text_kind, raw_snapshots in snapshots %}
        {% if not loop.first %}union all{% endif %}
        select
            source_system
            , course_id
            , '{{ text_kind }}' as text_kind
            , max(_file_modified_at) as file_modified_at
            , count(*) as row_count
        from ({{ newest_course_file_rows(raw_snapshots, extracted_at_column='extracted_at') }}) as newest_rows
        group by source_system, course_id
    {% endfor %}
)

, built as (
    select
        content_file_source_system
        , courserun_readable_id
        , content_file_text_kind
        , max(content_file_extracted_at) as file_modified_at
        , count(*) as row_count
    from {{ ref('stg__openedx__s3__course_text_snapshots') }}
    group by content_file_source_system, courserun_readable_id, content_file_text_kind
)

select
    expected.source_system
    , expected.course_id
    , expected.text_kind
    , expected.row_count as expected_row_count
    , built.row_count as built_row_count
from expected
left join built
    on expected.source_system = built.content_file_source_system
    and expected.course_id = built.courserun_readable_id
    and expected.text_kind = built.content_file_text_kind
where
    built.row_count is null
    or (built.file_modified_at = expected.file_modified_at and built.row_count != expected.row_count)
