{#-
    GENERATED FILE - DO NOT EDIT.

    Regenerate with `ol-dbt inventory history --write`; CI fails if this file and
    ingestion/inventory/units/superset__app_postgres.yml disagree.
-#}

{% snapshot snapshot_raw__superset__app__postgres__ab_user %}
{{ raw_history_snapshot(
    'raw__superset__app__postgres__ab_user',
    unique_key='id',
    live=false
) }}
{% endsnapshot %}

{% snapshot snapshot_raw__superset__app__postgres__dashboards %}
{{ raw_history_snapshot(
    'raw__superset__app__postgres__dashboards',
    unique_key='id',
    live=false
) }}
{% endsnapshot %}

{% snapshot snapshot_raw__superset__app__postgres__dbs %}
{{ raw_history_snapshot(
    'raw__superset__app__postgres__dbs',
    unique_key='id',
    live=false
) }}
{% endsnapshot %}

{% snapshot snapshot_raw__superset__app__postgres__slices %}
{{ raw_history_snapshot(
    'raw__superset__app__postgres__slices',
    unique_key='id',
    live=false
) }}
{% endsnapshot %}

{% snapshot snapshot_raw__superset__app__postgres__tables %}
{{ raw_history_snapshot(
    'raw__superset__app__postgres__tables',
    unique_key='id',
    live=false
) }}
{% endsnapshot %}
