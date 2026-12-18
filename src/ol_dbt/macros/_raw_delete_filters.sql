{#-
    GENERATED FILE - DO NOT EDIT.

    Regenerate with `ol-dbt inventory history --write`; CI fails if this file and
    ingestion/inventory/ disagree.

    Maps each raw table whose deletes have to be filtered in (a keyset, or the
    newest dlt load) to how. raw_delete_filter reads it, for the raw history
    snapshots and for staging alike.
-#}
{% macro raw_delete_filter_map() %}
    {% do return({
        'raw__learn_ai__app__postgres__ai_chatbots_chatresponserating': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'checkpoint_id', 'max_age_hours': 12, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mit_climate__api__articles': {'kind': 'latest_load', 'loader_time_column': '_dlt_load_id'},
        'raw__mitlearn__app__postgres__channels_channel': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 48, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitlearn__app__postgres__channels_channelunitdetail': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'channel_id', 'max_age_hours': 48, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitlearn__app__postgres__content_feedback_contentfeedback': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 48, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitlearn__app__postgres__learning_resources_learningresourceofferor': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'code', 'max_age_hours': 48, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitlearn__app__postgres__learning_resources_learningresourceplatform': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'code', 'max_age_hours': 48, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitlearn__app__postgres__learning_resources_learningresourcetopic': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 48, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitlearn__app__postgres__learning_resources_learningresourcetopicmapping': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 48, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitlearn__app__postgres__learning_resources_search_percolatequery': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 48, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitlearn__app__postgres__learning_resources_search_percolatequery_users': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 48, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitlearn__app__postgres__learning_resources_userlist': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 48, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitlearn__app__postgres__learning_resources_userlist_topics': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 48, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitlearn__app__postgres__learning_resources_userlistrelationship': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 48, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitlearn__app__postgres__profiles_profile_topic_interests': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 48, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitx__openedx__mysql__certificates_generatedcertificate': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 24, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitx__openedx__mysql__course_overviews_courseoverview': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 24, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitx__openedx__mysql__credit_crediteligibility': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 24, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitx__openedx__mysql__grades_persistentcoursegrade': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 24, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitx__openedx__mysql__grades_persistentsubsectiongrade': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 24, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitx__openedx__mysql__grades_persistentsubsectiongradeoverride': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 24, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitx__openedx__mysql__workflow_assessmentworkflow': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 24, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitxonline__openedx__mysql__grades_persistentcoursegrade': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 24, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitxonline__openedx__mysql__grades_persistentsubsectiongradeoverride': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 24, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitxonline__openedx__mysql__student_anonymoususerid': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 24, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__mitxonline__openedx__mysql__submissions_submission': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 24, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__ocw__studio__postgres__external_resources_externalresourcestate': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 12, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__ocw__studio__postgres__gdrive_sync_drivefile': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'file_id', 'max_age_hours': 12, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__ovs__postgres__dj_elastictranscoder_encodejob': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 12, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__ovs__postgres__ui_collection': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 12, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__ovs__postgres__ui_collectionedxendpoint': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 12, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__ovs__postgres__ui_edxendpoint': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 12, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__ovs__postgres__ui_encodejob': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 12, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__ovs__postgres__ui_video': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 12, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__xpro__openedx__mysql__certificates_generatedcertificate': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 48, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__xpro__openedx__mysql__credit_crediteligibility': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 48, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__xpro__openedx__mysql__grades_persistentcoursegrade': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 48, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__xpro__openedx__mysql__grades_persistentsubsectiongrade': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 48, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__xpro__openedx__mysql__grades_persistentsubsectiongradeoverride': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 48, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__xpro__openedx__mysql__workflow_assessmentworkflow': {'kind': 'keyset', 'loader_time_column': '_airbyte_extracted_at', 'key': 'id', 'max_age_hours': 48, 'keyset_lakes': [], 'lake_loader_time_columns': {'qa': '_dlt_load_id'}},
        'raw__youtube__api__channels': {'kind': 'latest_load', 'loader_time_column': '_dlt_load_id'},
        'raw__youtube__api__playlist_items': {'kind': 'latest_load', 'loader_time_column': '_dlt_load_id'},
        'raw__youtube__api__playlists': {'kind': 'latest_load', 'loader_time_column': '_dlt_load_id'},
        'raw__youtube__api__videos': {'kind': 'latest_load', 'loader_time_column': '_dlt_load_id'},
    }) %}
{% endmacro %}
