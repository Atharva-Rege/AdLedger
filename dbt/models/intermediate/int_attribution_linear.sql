-- Linear: each order's revenue is split equally across all qualifying sessions.
-- One row per (order, touchpoint); orders with none get one (direct) row with full credit.
with touchpoints as (
    select
        *,
        count(*) over (partition by order_id) as touchpoint_count
    from {{ ref('int_attribution_touchpoints') }}
)

select
    purchases.order_id,
    purchases.user_pseudo_id,
    purchases.purchase_ts,
    purchases.purchase_date,
    purchases.revenue_usd as order_revenue_usd,
    touchpoints.session_key as attributed_session_key,
    coalesce(touchpoints.campaign, '(direct)') as attributed_campaign,
    coalesce(1 / touchpoints.touchpoint_count, 1) as credit,
    purchases.revenue_usd * coalesce(1 / touchpoints.touchpoint_count, 1) as attributed_revenue_usd
from {{ ref('int_purchases') }} as purchases
left join touchpoints
    on purchases.order_id = touchpoints.order_id
