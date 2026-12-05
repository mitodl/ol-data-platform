{#-
    GENERATED FILE - DO NOT EDIT.

    Regenerate with `ol-dbt inventory history --write`; CI fails if this file and
    ingestion/inventory/units/keycloak__app_postgres.yml disagree.
-#}

{% snapshot snapshot_raw__keycloak__app__postgres__user_entity %}
{{ raw_history_snapshot(
    'raw__keycloak__app__postgres__user_entity',
    unique_key='id',
    live=false
) }}
{% endsnapshot %}
