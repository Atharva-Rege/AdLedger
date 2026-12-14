{{ config(
    partition_by={'field': 'date_day', 'data_type': 'date'},
    cluster_by=['campaign_id']
) }}

-- The single source of truth for spend, revenue and ROAS: one row per campaign per day.
-- Spend and revenue come from different systems, so the grain is the union of their keys
-- (a full outer join in effect): campaigns with spend but no revenue, and revenue from
-- unpaid channels, are both kept. Revenue from a campaign missing in the seed is kept
-- under campaign_id 'unmapped' so totals still reconcile and the relationships test fails.
with spend as (
    select
        cost_date as date_day,
        campaign_id,
        sum(impressions) as impressions,
        sum(clicks) as clicks,
        sum(conversions) as ads_conversions,
        sum(cost_usd) as spend_usd
    from {{ ref('stg_ads__cost') }}
    group by cost_date, campaign_id
),

last_touch as (
    select
        lt.purchase_date as date_day,
        coalesce(campaign_map.campaign_id, 'unmapped') as campaign_id,
        count(*) as orders_last_touch,
        sum(lt.revenue_usd) as revenue_last_touch_usd
    from {{ ref('int_attribution_last_touch') }} as lt
    left join {{ ref('campaign_map') }} as campaign_map
        on lt.attributed_campaign = campaign_map.campaign_name
    group by date_day, campaign_id
),

linear as (
    select
        li.purchase_date as date_day,
        coalesce(campaign_map.campaign_id, 'unmapped') as campaign_id,
        sum(li.credit) as orders_linear,
        sum(li.attributed_revenue_usd) as revenue_linear_usd
    from {{ ref('int_attribution_linear') }} as li
    left join {{ ref('campaign_map') }} as campaign_map
        on li.attributed_campaign = campaign_map.campaign_name
    group by date_day, campaign_id
),

keys as (
    select
        date_day,
        campaign_id
    from spend
    union distinct
    select
        date_day,
        campaign_id
    from last_touch
    union distinct
    select
        date_day,
        campaign_id
    from linear
)

select
    keys.date_day,
    keys.campaign_id,
    campaigns.campaign_name,
    campaigns.channel,
    campaigns.is_paid,
    coalesce(spend.impressions, 0) as impressions,
    coalesce(spend.clicks, 0) as clicks,
    coalesce(spend.ads_conversions, 0) as ads_conversions,
    coalesce(spend.spend_usd, 0) as spend_usd,
    coalesce(last_touch.orders_last_touch, 0) as orders_last_touch,
    coalesce(last_touch.revenue_last_touch_usd, 0) as revenue_last_touch_usd,
    coalesce(linear.orders_linear, 0) as orders_linear,
    coalesce(linear.revenue_linear_usd, 0) as revenue_linear_usd,
    safe_divide(last_touch.revenue_last_touch_usd, spend.spend_usd) as roas_last_touch,
    safe_divide(linear.revenue_linear_usd, spend.spend_usd) as roas_linear
from keys
left join spend
    on keys.date_day = spend.date_day and keys.campaign_id = spend.campaign_id
left join last_touch
    on keys.date_day = last_touch.date_day and keys.campaign_id = last_touch.campaign_id
left join linear
    on keys.date_day = linear.date_day and keys.campaign_id = linear.campaign_id
left join {{ ref('dim_campaign') }} as campaigns
    on keys.campaign_id = campaigns.campaign_id
