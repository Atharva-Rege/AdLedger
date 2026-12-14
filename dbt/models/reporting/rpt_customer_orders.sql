-- Looker Studio page 2. Orders with the customer attributes as they were on the order
-- date (SCD2 lookup) and whether the order came from a new or returning user.
select
    orders.order_id,
    orders.purchase_date,
    orders.revenue_usd,
    orders.last_touch_campaign_name,
    orders.user_device_category as device_category,
    orders.user_country as country,
    users.version as user_version,
    case when sessions.is_new_user then 'new' else 'returning' end as user_type
from {{ ref('fct_orders') }} as orders
left join {{ ref('dim_user') }} as users
    on orders.user_sk = users.user_sk
left join {{ ref('fct_sessions') }} as sessions
    on orders.session_key = sessions.session_key
