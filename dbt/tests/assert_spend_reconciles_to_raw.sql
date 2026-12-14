-- Reconciliation: spend in the mart equals cost in the raw table, every day.
-- If this fails, a model between raw and the mart dropped, duplicated or re-priced rows.
with raw_spend as (
    select
        cost_date as date_day,
        sum(cost_usd) as raw_cost_usd
    from {{ source('raw', 'ads_cost') }}
    where cost_date >= date_sub(current_date(), interval {{ var('lookback_days') }} day)
    group by cost_date
),

mart_spend as (
    select
        date_day,
        sum(spend_usd) as mart_spend_usd
    from {{ ref('fct_campaign_daily') }}
    group by date_day
)

select
    coalesce(raw_spend.date_day, mart_spend.date_day) as date_day,
    raw_spend.raw_cost_usd,
    mart_spend.mart_spend_usd,
    coalesce(mart_spend.mart_spend_usd, 0) - coalesce(raw_spend.raw_cost_usd, 0) as difference_usd
from raw_spend
full outer join mart_spend
    on raw_spend.date_day = mart_spend.date_day
where
    abs(coalesce(mart_spend.mart_spend_usd, 0) - coalesce(raw_spend.raw_cost_usd, 0))
    > {{ var('reconciliation_tolerance_usd') }}
