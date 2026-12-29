{{ config(
    materialized='incremental',
    unique_key=['platform', 'studentmodulehistoryextended_id'],
    incremental_strategy='insert_then_delete',
    build_version_column='problem_submission_build_version',
    on_schema_change='append_new_columns',
    views_enabled=false,
    partition_by=(['platform'] if target.type == 'starrocks' else none),
    properties=(
        none if target.type == 'starrocks'
        else {"partitioning": "ARRAY['platform']"}
    ),
) }}

{#-
    An incremental run reads each platform's submissions from the last
    problem_submission_lookback_days before its newest stored one, and adds those not
    stored yet. A watermark alone loses rows: a submission is dropped by the inner join
    to studentmodule until its parent row arrives, and one made while a sync is running
    is often copied a sync ahead of a parent created minutes earlier. By the next build
    newer submissions had moved the watermark past it. On production that lost 28,186
    MITx Online submissions made between 2026-11-06 and 2026-12-27.

    To recover older ones, run this model and tfact_problem_events, which reads it,
    once with a longer lookback:
        --vars '{problem_submission_lookback_days: 90}'

    A platform with nothing stored has no date here, and is read in full.

    An incremental run also writes a re-keyed learner's stored rows again, however old
    (see stale_learners_*). insert_then_delete, because a delete+insert that fails
    between its two commits would lose them, and the lookback only restores recent ones.
    views_enabled=false because the batch reads the stored rows, so it has to be a table
    by the time the insert runs.
-#}
{%- set read_from = {} -%}
{#- A unit test's {{ this }} is a fixture CTE, not a table run_query can read, so a
    unit test sets the dates per platform with this var instead. -#}
{%- if model.resource_type == 'unit_test' -%}
    {%- do read_from.update(var('tfact_studentmodule_problems_unit_test_read_from', {})) -%}
{%- elif execute and is_incremental() -%}
    {%- for row in run_query('select platform, max(event_timestamp) from ' ~ this ~ ' group by platform') -%}
        {%- do read_from.update({
            row[0]: (
                modules.datetime.date.fromisoformat((row[1] | string)[:10])
                - modules.datetime.timedelta(days=var('problem_submission_lookback_days') | int)
            ).isoformat()
        }) -%}
    {%- endfor -%}
{%- endif %}

with
{% if read_from %}
stored_submissions as (
    select
        platform
        , studentmodulehistoryextended_id
    from {{ this }}
    where event_timestamp >= cast('{{ read_from.values() | min }}' as date)
)

,
{% endif %}
mitxonline_studentmodule_problems as (
    {{ generate_studentmodule_problem_events(
        ref('stg__mitxonline__openedx__mysql__courseware_studentmodule'),
        ref('stg__mitxonline__openedx__courseware_studentmodulehistoryextended'),
        'openedx_user_id',
        'mitxonline',
        read_from=read_from.get('mitxonline')
    ) }}
)

, mitxpro_studentmodule_problems as (
    {{ generate_studentmodule_problem_events(
        ref('stg__mitxpro__openedx__mysql__courseware_studentmodule'),
        ref('stg__mitxpro__openedx__courseware_studentmodulehistoryextended'),
        'openedx_user_id',
        'mitxpro',
        read_from=read_from.get('mitxpro')
    ) }}
)

, mitxresidential_studentmodule_problems as (
    {{ generate_studentmodule_problem_events(
        ref('stg__mitxresidential__openedx__courseware_studentmodule'),
        ref('stg__mitxresidential__openedx__courseware_studentmodulehistoryextended'),
        'user_id',
        'residential',
        read_from=read_from.get('residential')
    ) }}
)

, users as (
    select
        user_pk
        , mitxonline_openedx_user_id
        , mitxpro_openedx_user_id
        , residential_openedx_user_id
        , user_mitxonline_username
        , user_mitxpro_username
        , user_residential_username
    from {{ ref('dim_user') }}
)

-- Per-platform deduped lookups prevent fan-out when the same openedx_user_id
-- appears in multiple dim_user rows (merged identities).
, mitxonline_users as (
    select min(user_pk) as user_pk, mitxonline_openedx_user_id, {{ arbitrary('user_mitxonline_username') }} as user_username
    from users
    where mitxonline_openedx_user_id is not null
    group by mitxonline_openedx_user_id
)

, mitxpro_users as (
    select min(user_pk) as user_pk, mitxpro_openedx_user_id, {{ arbitrary('user_mitxpro_username') }} as user_username
    from users
    where mitxpro_openedx_user_id is not null
    group by mitxpro_openedx_user_id
)

, residential_users as (
    select min(user_pk) as user_pk, residential_openedx_user_id, {{ arbitrary('user_residential_username') }} as user_username
    from users
    where residential_openedx_user_id is not null
    group by residential_openedx_user_id
)

, mitxonline_studentmodule_combined as (
    select
        users.user_pk as user_fk
        , 'mitxonline' as platform
        , sm.user_id as openedx_user_id
        , users.user_username as user_username
        , sm.courserun_readable_id
        , sm.studentmodule_id
        , sm.studentmodulehistoryextended_id
        , sm.coursestructure_block_id as problem_block_id
        , sm.attempt
        , sm.seed
        , sm.correct_map
        , sm.answers
        , sm.grade
        , sm.max_grade
        , sm.success
        , sm.event_timestamp
        , {{ cast_timestamp_to_iso8601('sm.event_timestamp') }} as event_timestamp_iso8601
        , {{ iso8601_to_time_key(cast_timestamp_to_iso8601('sm.event_timestamp')) }} as time_fk
        , {{ iso8601_to_date_key(cast_timestamp_to_iso8601('sm.event_timestamp')) }} as date_fk
    from mitxonline_studentmodule_problems as sm
    left join mitxonline_users as users on sm.user_id = users.mitxonline_openedx_user_id
)

, mitxpro_studentmodule_combined as (
    select
        users.user_pk as user_fk
        , 'mitxpro' as platform
        , sm.user_id as openedx_user_id
        , users.user_username as user_username
        , sm.courserun_readable_id
        , sm.studentmodule_id
        , sm.studentmodulehistoryextended_id
        , sm.coursestructure_block_id as problem_block_id
        , sm.attempt
        , sm.seed
        , sm.correct_map
        , sm.answers
        , sm.grade
        , sm.max_grade
        , sm.success
        , sm.event_timestamp
        , {{ cast_timestamp_to_iso8601('sm.event_timestamp') }} as event_timestamp_iso8601
        , {{ iso8601_to_time_key(cast_timestamp_to_iso8601('sm.event_timestamp')) }} as time_fk
        , {{ iso8601_to_date_key(cast_timestamp_to_iso8601('sm.event_timestamp')) }} as date_fk
    from mitxpro_studentmodule_problems as sm
    left join mitxpro_users as users on sm.user_id = users.mitxpro_openedx_user_id
)

, residential_studentmodule_combined as (
    select
        users.user_pk as user_fk
        , 'residential' as platform
        , sm.user_id as openedx_user_id
        , users.user_username as user_username
        , sm.courserun_readable_id
        , sm.studentmodule_id
        , sm.studentmodulehistoryextended_id
        , sm.coursestructure_block_id as problem_block_id
        , sm.attempt
        , sm.seed
        , sm.correct_map
        , sm.answers
        , sm.grade
        , sm.max_grade
        , sm.success
        , sm.event_timestamp
        , {{ cast_timestamp_to_iso8601('sm.event_timestamp') }} as event_timestamp_iso8601
        , {{ iso8601_to_time_key(cast_timestamp_to_iso8601('sm.event_timestamp')) }} as time_fk
        , {{ iso8601_to_date_key(cast_timestamp_to_iso8601('sm.event_timestamp')) }} as date_fk
    from mitxresidential_studentmodule_problems as sm
    left join residential_users as users on sm.user_id = users.residential_openedx_user_id
)

{% if is_incremental() %}
-- Stored rows whose user_fk is no longer the one dim_user gives their learner. dim_user
-- re-keys a learner when their accounts are merged or split, and the reads above only add
-- submissions, so without this the old ones keep a key that is gone from dim_user.
-- A learner who is no longer in dim_user keeps the stored key. The distinct
-- (user id, user_fk) pairs are compared first, as in tfact_problem_events, so that only
-- the rows of a re-keyed learner are read in full.
{%- set stale_key_platforms = ['mitxonline', 'mitxpro', 'residential'] %}
{%- for stale_platform in stale_key_platforms %}

, stale_learners_{{ stale_platform }} as (
    select
        stored_keys.openedx_user_id
        , stored_keys.user_fk as stored_user_fk
        , users.user_pk
        , users.user_username
    from (
        select distinct
            openedx_user_id
            , user_fk
        from {{ this }}
        where platform = '{{ stale_platform }}'
    ) as stored_keys
    inner join {{ stale_platform }}_users as users
        on stored_keys.openedx_user_id = users.{{ stale_platform }}_openedx_user_id
    where {{ is_distinct_from('users.user_pk', 'stored_keys.user_fk') }}
)

, stale_key_{{ stale_platform }} as (
    -- distinct, because a build that failed before its delete leaves two stored rows for
    -- a submission.
    select distinct
        stale.user_pk as user_fk
        , stored.platform
        , stored.openedx_user_id
        , stale.user_username
        , stored.courserun_readable_id
        , stored.studentmodule_id
        , stored.studentmodulehistoryextended_id
        , stored.problem_block_id
        , stored.attempt
        , stored.seed
        , stored.correct_map
        , stored.answers
        , stored.grade
        , stored.max_grade
        , stored.success
        , stored.event_timestamp
        , stored.event_timestamp_iso8601
        , stored.time_fk
        , stored.date_fk
    from {{ this }} as stored
    inner join stale_learners_{{ stale_platform }} as stale
        on
            stored.openedx_user_id = stale.openedx_user_id
            and not ({{ is_distinct_from('stored.user_fk', 'stale.stored_user_fk') }})
    where stored.platform = '{{ stale_platform }}'
)
{%- endfor %}
{% endif %}

, combined as (
    select *
    from mitxonline_studentmodule_combined

    union all

    select *
    from mitxpro_studentmodule_combined

    union all

    select *
    from residential_studentmodule_combined
    {%- if is_incremental() %}
    {%- for stale_platform in stale_key_platforms %}

    union all

    select *
    from stale_key_{{ stale_platform }}
    {%- endfor %}
    {%- endif %}
)

select
    user_fk
    , platform
    , openedx_user_id
    , user_username
    , courserun_readable_id
    , studentmodule_id
    , studentmodulehistoryextended_id
    , problem_block_id
    , attempt
    , seed
    , correct_map
    , answers
    , grade
    , max_grade
    , success
    , event_timestamp
    , event_timestamp_iso8601
    , time_fk
    , date_fk
    , {{ dbt_build_version() }} as problem_submission_build_version
from combined
