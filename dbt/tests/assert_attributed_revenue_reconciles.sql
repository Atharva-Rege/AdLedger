-- Reconciliation: both attribution models hand out exactly the revenue that exists,
-- and so does the campaign mart. Any gap means orders were dropped or double counted.
with expected as (
    select sum(revenue_usd) as revenue_usd
    from {{ ref('int_purchases') }}
),

attributed as (
    select
        'int_attribution_last_touch' as layer,
        sum(revenue_usd) as revenue_usd
    from {{ ref('int_attribution_last_touch') }}
    union all
    select
        'int_attribution_linear' as layer,
        sum(attributed_revenue_usd) as revenue_usd
    from {{ ref('int_attribution_linear') }}
    union all
    select
        'fct_campaign_daily.revenue_last_touch_usd' as layer,
        sum(revenue_last_touch_usd) as revenue_usd
    from {{ ref('fct_campaign_daily') }}
    union all
    select
        'fct_campaign_daily.revenue_linear_usd' as layer,
        sum(revenue_linear_usd) as revenue_usd
    from {{ ref('fct_campaign_daily') }}
)

select
    attributed.layer,
    attributed.revenue_usd,
    expected.revenue_usd as expected_revenue_usd,
    attributed.revenue_usd - expected.revenue_usd as difference_usd
from attributed
cross join expected
where abs(attributed.revenue_usd - expected.revenue_usd) > {{ var('reconciliation_tolerance_usd') }}
