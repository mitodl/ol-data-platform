-- MITx Online replaces every rate daily under new ids, and the raw history snapshot
-- records them as aged out, so its dbt_valid_from/dbt_valid_to don't say which rate
-- was in effect when. A rate is in effect from its created_on until the created_on of
-- the next rate for the same currency. Each id keeps its latest version, which also
-- drops the delete marker the 2026-12-02 allow-list run wrote for every old rate and
-- any admin edit made before the next replacement.
with versions as (
    select
        id
        , currency_code
        , description
        , exchange_rate
        , created_on
        , row_number() over (partition by id order by dbt_valid_from desc) as version_rank
    from {{ ref('snapshot_raw__mitxonline__app__postgres__flexiblepricing_currencyexchangerate') }}
)

, periods as (
    select
        id
        , currency_code
        , description
        , exchange_rate
        , created_on as effective_from
        , lead(created_on) over (partition by currency_code order by created_on nulls last) as effective_to
    from versions
    where version_rank = 1
)

select
    id as currencyexchangerate_id
    , currency_code as currencyexchangerate_currency_code
    , description as currencyexchangerate_description
    , exchange_rate as currencyexchangerate_exchange_rate
    , {{ cast_timestamp_to_iso8601('effective_from') }} as currencyexchangerate_effective_from
    , {{ cast_timestamp_to_iso8601('effective_to') }} as currencyexchangerate_effective_to
from periods
