-- Looker Studio page 1. fct_campaign_daily in long format with an attribution_model
-- column, so a single dropdown control toggles last-touch vs linear.
select
    date_day,
    campaign_id,
    campaign_name,
    channel,
    is_paid,
    'last_touch' as attribution_model,
    impressions,
    clicks,
    spend_usd,
    orders_last_touch as orders,
    revenue_last_touch_usd as revenue_usd,
    roas_last_touch as roas
from {{ ref('fct_campaign_daily') }}

union all

select
    date_day,
    campaign_id,
    campaign_name,
    channel,
    is_paid,
    'linear' as attribution_model,
    impressions,
    clicks,
    spend_usd,
    orders_linear as orders,
    revenue_linear_usd as revenue_usd,
    roas_linear as roas
from {{ ref('fct_campaign_daily') }}
