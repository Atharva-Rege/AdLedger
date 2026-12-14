-- Last non-direct touch: each order goes 100% to the latest qualifying session.
-- Orders with no qualifying session fall back to (direct), so attributed revenue
-- always sums to total revenue (tested in tests/assert_attributed_revenue_reconciles.sql).
with last_touch as (
    select *
    from {{ ref('int_attribution_touchpoints') }}
    where true
    qualify row_number() over (partition by order_id order by session_start_ts desc, session_key desc) = 1
)

select
    purchases.order_id,
    purchases.user_pseudo_id,
    purchases.purchase_ts,
    purchases.purchase_date,
    purchases.revenue_usd,
    last_touch.session_key as attributed_session_key,
    last_touch.session_start_ts as attributed_session_start_ts,
    coalesce(last_touch.campaign, '(direct)') as attributed_campaign,
    last_touch.order_id is null as is_direct_fallback
from {{ ref('int_purchases') }} as purchases
left join last_touch
    on purchases.order_id = last_touch.order_id
