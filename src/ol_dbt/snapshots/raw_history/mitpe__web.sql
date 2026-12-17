{#-
    GENERATED FILE - DO NOT EDIT.

    Regenerate with `ol-dbt inventory history --write`; CI fails if this file and
    ingestion/inventory/units/mitpe__web.yml disagree.
-#}

{% snapshot snapshot_raw__mitpe__web__course_pages %}
{{ raw_history_snapshot(
    'raw__mitpe__web__course_pages',
    unique_key='url',
    ignore_columns=['retrieved_at'],
    live=false
) }}
{% endsnapshot %}
