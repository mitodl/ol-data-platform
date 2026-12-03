{#-
    GENERATED FILE - DO NOT EDIT.

    Regenerate with `ol-dbt inventory history --write`; CI fails if this file and
    ingestion/inventory/units/podcast__rss.yml disagree.
-#}

{% snapshot snapshot_raw__podcast__rss__channels %}
{{ raw_history_snapshot(
    'raw__podcast__rss__channels',
    unique_key='rss_url',
    absence='aged_out',
    live=true
) }}
{% endsnapshot %}

{% snapshot snapshot_raw__podcast__rss__episodes %}
{{ raw_history_snapshot(
    'raw__podcast__rss__episodes',
    unique_key=['channel_rss_url', 'episode_key'],
    absence='aged_out',
    live=true
) }}
{% endsnapshot %}
