{#-
    GENERATED FILE - DO NOT EDIT.

    Regenerate with `ol-dbt inventory history --write`; CI fails if this file and
    ingestion/inventory/units/oll__api.yml disagree.
-#}

{% snapshot snapshot_raw__oll__api__courses %}
{{ raw_history_snapshot(
    'raw__oll__api__courses',
    unique_key='course_id',
    ignore_columns=['retrieved_at'],
    live=false
) }}
{% endsnapshot %}
