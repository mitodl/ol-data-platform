{#-
    GENERATED FILE - DO NOT EDIT.

    Regenerate with `ol-dbt inventory history --write`; CI fails if this file and
    ingestion/inventory/units/see__web.yml disagree.
-#}

{% snapshot snapshot_raw__see__web__course_pages %}
{{ raw_history_snapshot(
    'raw__see__web__course_pages',
    unique_key='course_id',
    ignore_columns=['retrieved_at'],
    live=false
) }}
{% endsnapshot %}
