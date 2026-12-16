{{ config(
    materialized='incremental',
    unique_key='payment_key',
    incremental_strategy='delete+insert',
    on_schema_change='append_new_columns'
) }}

{#- The first incremental run after is_successful is added reads a target without the column.
    In a unit test `this` is the fixture's name, a string, which always has it. -#}
{%- set target_has_is_successful = false -%}
{%- if is_incremental() and this is string -%}
    {%- set target_has_is_successful = true -%}
{%- elif is_incremental() -%}
    {%- set target_columns = adapter.get_columns_in_relation(this) | map(attribute='name') | map('lower') | list -%}
    {%- set target_has_is_successful = 'is_successful' in target_columns -%}
{%- endif %}

-- Consolidate payments from all platforms
with mitxonline_payments as (
    select
        transaction_id as payment_id
        , order_id
        , null as user_id
        -- The app wrote 0 on some accepted payments, so those take the processor's
        -- req_amount. Zero-dollar orders have no req_amount and stay at 0.
        , case
            when transaction_status = 'ACCEPT'
                then coalesce(nullif(transaction_amount, 0), transaction_payment_amount, transaction_amount)
            else transaction_amount
        end as transaction_amount
        , transaction_type
        , transaction_status
        , transaction_payment_method as payment_method
        , transaction_created_on
        , 'mitxonline' as platform
    from {{ ref('int__mitxonline__ecommerce_transaction') }}
)

, mitxpro_payments as (
    select
        receipt_id as payment_id
        , order_id
        , null as user_id
        , receipt_payment_amount as transaction_amount
        , receipt_transaction_type as transaction_type
        , receipt_transaction_status as transaction_status
        , receipt_payment_method as payment_method
        , receipt_created_on as transaction_created_on
        , 'mitxpro' as platform
    from {{ ref('int__mitxpro__ecommerce_receipt') }}
)

, combined_payments as (
    select * from mitxonline_payments
    union all
    select * from mitxpro_payments
)

-- Bridge from payment/receipt → order → user (payment sources carry null user_id by design).
-- Use staging order tables (order grain) rather than the intermediate models, which join
-- to lines and would fan out for multi-line orders.
, order_user_lookup as (
    select
        order_id
        , order_purchaser_user_id as user_id
        , 'mitxonline' as platform
    from {{ ref('stg__mitxonline__app__postgres__ecommerce_order') }}
    union all
    select
        order_id
        , order_purchaser_user_id as user_id
        , 'mitxpro' as platform
    from {{ ref('stg__mitxpro__app__postgres__ecommerce_order') }}
)

-- Join to dimensions for FKs
, user_lookup as (
    select
        user_pk
        , mitxonline_application_user_id
        , mitxpro_application_user_id
    from {{ ref('dim_user') }}
    where user_pk is not null
)

, dim_platform_lookup as (
    select platform_pk, platform_readable_id
    from {{ ref('dim_platform') }}
)

, dim_payment_method as (
    select payment_method_pk, payment_method_code
    from {{ ref('dim_payment_method') }}
)

, payments_with_fks as (
    select
        combined_payments.*
        , coalesce(
            case when combined_payments.platform = 'mitxonline'
                then ul_mitxonline.user_pk
            end,
            case when combined_payments.platform = 'mitxpro'
                then ul_mitxpro.user_pk
            end
        ) as user_fk
        , dim_platform_lookup.platform_pk as platform_fk
        , dim_payment_method.payment_method_pk as payment_method_fk
        , {{ iso8601_to_date_key('transaction_created_on') }} as payment_date_key
        , coalesce(combined_payments.transaction_status = 'ACCEPT', false) as is_successful
    from combined_payments
    left join order_user_lookup as oul
        on combined_payments.order_id = oul.order_id
        and combined_payments.platform = oul.platform
    left join user_lookup as ul_mitxonline
        on combined_payments.platform = 'mitxonline'
        and oul.user_id = ul_mitxonline.mitxonline_application_user_id
    left join user_lookup as ul_mitxpro
        on combined_payments.platform = 'mitxpro'
        and oul.user_id = ul_mitxpro.mitxpro_application_user_id
    left join dim_platform_lookup
        on combined_payments.platform = dim_platform_lookup.platform_readable_id
    left join dim_payment_method on combined_payments.payment_method = dim_payment_method.payment_method_code
)

{% if is_incremental() %}
-- Pre-compute per-platform watermarks to avoid the correlated subquery anti-pattern.
-- Without this, Trino fans out to (left rows × target rows per platform) intermediate
-- rows for the AssignUniqueId + LeftJoin + StreamingAggregate execution pattern.
, incremental_watermarks as (
    select platform as watermark_platform, max(transaction_created_on) as max_created_on
    from {{ this }}
    group by platform
)

-- Snapshot of the target's current rows, used to re-select any whose user_fk has gone
-- stale after a dim_user re-key, or whose amount or is_successful no longer match the
-- rule. The source row itself did not change, so the created_on watermark alone would
-- never catch them. One row per key: a key a past run wrote twice would otherwise match
-- each source row twice and be written twice again. It is re-selected instead, so
-- delete+insert leaves one copy.
, stale_user_fk_lookup as (
    select
        payment_key
        , max(user_fk) as stored_user_fk
        , max(transaction_amount) as stored_transaction_amount
        , {% if target_has_is_successful %}max(is_successful){% else %}cast(null as boolean){% endif %}
            as stored_is_successful
        , count(*) > 1 as stored_has_copies
    from {{ this }}
    group by payment_key
)
{% endif %}

, final as (
    select
        {{ dbt_utils.generate_surrogate_key([
            'cast(pwf.payment_id as varchar)',
            'pwf.platform'
        ]) }} as payment_key
        , pwf.payment_id
        , pwf.order_id
        , pwf.payment_date_key
        , pwf.user_fk
        , pwf.platform_fk
        , pwf.platform
        , pwf.payment_method_fk
        , pwf.transaction_amount
        , pwf.transaction_type
        , pwf.transaction_status
        , pwf.is_successful
        , pwf.transaction_created_on
    from payments_with_fks as pwf

    {% if is_incremental() %}
    -- left join preserves payments from platforms not yet in the target table
    left join incremental_watermarks w on w.watermark_platform = pwf.platform
    left join stale_user_fk_lookup as sufk
        on sufk.payment_key = {{ dbt_utils.generate_surrogate_key([
            "cast(pwf.payment_id as varchar)",
            "pwf.platform"
        ]) }}
    where (
        w.max_created_on is null  -- platform not yet in target, include all
        -- >= re-reads the payments created in the watermark's own instant, which a
        -- later load can add to; delete+insert on payment_key replaces them
        or pwf.transaction_created_on >= w.max_created_on
        or pwf.transaction_created_on is null
        -- dim_user re-key: re-select rows whose resolved user_fk no longer matches the target
        or {{ is_distinct_from('sufk.stored_user_fk', 'pwf.user_fk') }}
        -- the amount or the flag's rule changed, including every row on the run that adds the flag
        or {{ is_distinct_from('sufk.stored_transaction_amount', 'pwf.transaction_amount') }}
        or {{ is_distinct_from('sufk.stored_is_successful', 'pwf.is_successful') }}
        or sufk.stored_has_copies
    )
    {% endif %}
)

-- No dedup here: each lookup above is unique on its join key, so a duplicate payment_key
-- means a source or a lookup lost its grain. The error-severity unique test on
-- payment_key reports it. A row_number here would keep one copy's FKs at random.
select * from final
