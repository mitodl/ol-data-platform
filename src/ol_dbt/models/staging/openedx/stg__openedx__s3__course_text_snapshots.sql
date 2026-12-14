{#
  The rows of each Open edX course run's newest document and transcript
  snapshots, read once so the files stg__openedx__s3__course_document_text and
  stg__openedx__s3__course_transcript_text give and the bundle version
  int__openedx__content_files checks them by come from the same pick of newest
  file. Each read of the raw tables picks again, and a load landing between two
  reads would pair one snapshot's version with another's files.

  An empty snapshot is one marker row with no file path, kept here because it is
  the only row that names its bundle. Columns newer than a raw table (dlt adds
  them on the first load of a file that has them) read as null until then.

  Galaxy's partitioned hash join drops whole pages of rows that carry the
  extracted text: the production builds of 2026-11-27 to 11-30 were each short
  by 174k to 218k document rows, a different count each time, while the same
  query without the text column was exact. Broadcasting
  the newest-file pick (one row per course file) keeps the text out of that
  join. assert_course_text_snapshots_keep_every_newest_row checks the result.

  Text over max_text_bytes is dropped, with status skipped_too_large, where the
  raw table is read. Galaxy's fault-tolerant exchange moves rows between stages in
  pages of at most 64 MiB, other rows included, and from 2026-12-10 every
  production build failed on the 113 MB text of one CSV (course-v1:MITx+IDS.S24x+1T2027,
  static/recitations/data/electricity_demand_timeseries.csv). On 2026-12-12 no
  other text in either raw table was over 18.7 MB.
#}
{{ config(pre_hook="{{ trino_session_property('join_distribution_type', 'BROADCAST') }}") }}
{% set max_text_bytes = 33554432 %}
{% set snapshots = [
    ('document', source('ol_warehouse_raw_data', 'raw__openedx__s3__course_document_text')),
    ('transcript', source('ol_warehouse_raw_data', 'raw__openedx__s3__course_transcript_text')),
] %}

{% for text_kind, raw_snapshots in snapshots %}
    {% set capped_snapshots %}
        (
            select
                {{ dbt_utils.star(raw_snapshots, except=['content', 'extraction_status']) }}
                , case when {{ byte_length('content') }} > {{ max_text_bytes }} then null else content end as content
                , case
                    when {{ byte_length('content') }} > {{ max_text_bytes }} then 'skipped_too_large'
                    else extraction_status
                end as extraction_status
            from {{ raw_snapshots }}
        )
    {% endset %}
    {% if not loop.first %}union all{% endif %}
    select
        course_id                               as courserun_readable_id
        , source_system                         as content_file_source_system
        , '{{ text_kind }}'                     as content_file_text_kind
        , file_path                             as content_file_path
        -- Older failed rows have no file_extension; Path.suffix of the path.
        , coalesce(
            file_extension, lower({{ regexp_extract_or_null('file_path', "'\\.[^./]*$'") }})
        )                                       as content_file_extension
        , content_type                          as content_file_mime_type
        , cast(size_bytes as bigint)            as content_file_size_bytes
        , content                               as content_file_text
        , extraction_status                     as content_file_extraction_status
        , _file_modified_at                     as content_file_extracted_at
        , {{ 'static_references' if relation_has_column(raw_snapshots, 'static_references')
            else 'cast(null as varchar)' }}     as content_file_static_references
        , {{ 'static_assets_version' if relation_has_column(raw_snapshots, 'static_assets_version')
            else 'cast(null as varchar)' }}     as content_file_static_assets_version
    from ({{ newest_course_file_rows(capped_snapshots, extracted_at_column='extracted_at') }}) as newest_rows
{% endfor %}
