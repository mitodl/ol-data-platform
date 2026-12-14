{#-
  Rebuild from raw in id ranges with the studentmodulehistory_reprocess_from_id /
  studentmodulehistory_reprocess_before_id vars (macros/openedx_staging.sql, and
  docs/STARROCKS_MIGRATION.md, "Rebuilding the largest models from raw"). A full
  refresh deduplicates both raw history tables in one query, which ran a
  StarRocks CN out of process memory on 2026-12-03.
-#}
{{ config(
    materialized="incremental",
    unique_key="studentmodulehistoryextended_id",
    incremental_strategy='delete+insert',
    views_enabled=false
) }}

{{ stg_openedx_courseware_studentmodulehistoryextended(
    'raw__mitx__openedx__mysql__coursewarehistoryextended_studentmodulehistoryextended'
    , backfill_raw_table='raw__mitx__openedx__mysql__courseware_studentmodulehistory'
) }}
