{#-
    GENERATED FILE - DO NOT EDIT.

    Regenerate with `ol-dbt inventory history --write`; CI fails if this file and
    ingestion/inventory/units/mitlearn__app_postgres.yml disagree.
-#}

{% snapshot snapshot_raw__mitlearn__app__postgres__channels_channel %}
{{ raw_history_snapshot(
    'raw__mitlearn__app__postgres__channels_channel',
    unique_key='id',
    live=true
) }}
{% endsnapshot %}

{% snapshot snapshot_raw__mitlearn__app__postgres__channels_channelunitdetail %}
{{ raw_history_snapshot(
    'raw__mitlearn__app__postgres__channels_channelunitdetail',
    unique_key='channel_id',
    live=true
) }}
{% endsnapshot %}

{% snapshot snapshot_raw__mitlearn__app__postgres__content_feedback_contentfeedback %}
{{ raw_history_snapshot(
    'raw__mitlearn__app__postgres__content_feedback_contentfeedback',
    unique_key='id',
    live=true
) }}
{% endsnapshot %}

{% snapshot snapshot_raw__mitlearn__app__postgres__learning_resources_learningresourceofferor %}
{{ raw_history_snapshot(
    'raw__mitlearn__app__postgres__learning_resources_learningresourceofferor',
    unique_key='code',
    varchar_array_columns=['audience', 'certifications', 'content_types', 'fee', 'formats', 'offerings'],
    live=true
) }}
{% endsnapshot %}

{% snapshot snapshot_raw__mitlearn__app__postgres__learning_resources_learningresourceplatform %}
{{ raw_history_snapshot(
    'raw__mitlearn__app__postgres__learning_resources_learningresourceplatform',
    unique_key='code',
    live=true
) }}
{% endsnapshot %}

{% snapshot snapshot_raw__mitlearn__app__postgres__learning_resources_learningresourcetopic %}
{{ raw_history_snapshot(
    'raw__mitlearn__app__postgres__learning_resources_learningresourcetopic',
    unique_key='id',
    live=true
) }}
{% endsnapshot %}

{% snapshot snapshot_raw__mitlearn__app__postgres__learning_resources_learningresourcetopicmapping %}
{{ raw_history_snapshot(
    'raw__mitlearn__app__postgres__learning_resources_learningresourcetopicmapping',
    unique_key='id',
    live=true
) }}
{% endsnapshot %}

{% snapshot snapshot_raw__mitlearn__app__postgres__learning_resources_search_percolatequery %}
{{ raw_history_snapshot(
    'raw__mitlearn__app__postgres__learning_resources_search_percolatequery',
    unique_key='id',
    live=true
) }}
{% endsnapshot %}

{% snapshot snapshot_raw__mitlearn__app__postgres__learning_resources_search_percolatequery_users %}
{{ raw_history_snapshot(
    'raw__mitlearn__app__postgres__learning_resources_search_percolatequery_users',
    unique_key='id',
    live=true
) }}
{% endsnapshot %}

{% snapshot snapshot_raw__mitlearn__app__postgres__learning_resources_userlist %}
{{ raw_history_snapshot(
    'raw__mitlearn__app__postgres__learning_resources_userlist',
    unique_key='id',
    live=true
) }}
{% endsnapshot %}

{% snapshot snapshot_raw__mitlearn__app__postgres__learning_resources_userlist_topics %}
{{ raw_history_snapshot(
    'raw__mitlearn__app__postgres__learning_resources_userlist_topics',
    unique_key='id',
    live=true
) }}
{% endsnapshot %}

{% snapshot snapshot_raw__mitlearn__app__postgres__learning_resources_userlistrelationship %}
{{ raw_history_snapshot(
    'raw__mitlearn__app__postgres__learning_resources_userlistrelationship',
    unique_key='id',
    live=true
) }}
{% endsnapshot %}

{% snapshot snapshot_raw__mitlearn__app__postgres__profiles_profile %}
{{ raw_history_snapshot(
    'raw__mitlearn__app__postgres__profiles_profile',
    unique_key='id',
    varchar_array_columns=['delivery', 'goals'],
    live=true
) }}
{% endsnapshot %}

{% snapshot snapshot_raw__mitlearn__app__postgres__profiles_profile_topic_interests %}
{{ raw_history_snapshot(
    'raw__mitlearn__app__postgres__profiles_profile_topic_interests',
    unique_key='id',
    live=true
) }}
{% endsnapshot %}

{% snapshot snapshot_raw__mitlearn__app__postgres__users_user %}
{{ raw_history_snapshot(
    'raw__mitlearn__app__postgres__users_user',
    unique_key='id',
    live=true
) }}
{% endsnapshot %}
