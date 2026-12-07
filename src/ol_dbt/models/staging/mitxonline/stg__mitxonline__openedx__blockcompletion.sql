{{ config(
    materialized="incremental",
    unique_key="blockcompletion_id",
    incremental_strategy='delete+insert',
    views_enabled=false
) }}

{{ stg_openedx_blockcompletion('raw__mitxonline__openedx__mysql__completion_blockcompletion') }}
