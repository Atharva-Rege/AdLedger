{{ config(
    partition_by={'field': 'purchase_date', 'data_type': 'date'},
    cluster_by=['last_touch_campaign_id']
) }}

-- One row per order, with its last-touch campaign and the user version valid on the
-- order date (so a user who later switched country keeps the old country on old orders).
select
    purchases.order_id,
    purchases.transaction_id,
    purchases.user_pseudo_id,
    users.user_sk,
    purchases.purchase_date,
    purchases.purchase_ts,
    purchases.revenue_usd,
    purchases.session_key,
    last_touch.attributed_campaign as last_touch_campaign_name,
    coalesce(campaign_map.campaign_id, 'unmapped') as last_touch_campaign_id,
    last_touch.is_direct_fallback,
    users.device_category as user_device_category,
    users.country as user_country,
    row_number() over (
        partition by purchases.user_pseudo_id order by purchases.purchase_ts, purchases.order_id
    ) = 1 as is_first_order_in_window
from {{ ref('int_purchases') }} as purchases
inner join {{ ref('int_attribution_last_touch') }} as last_touch
    on purchases.order_id = last_touch.order_id
left join {{ ref('campaign_map') }} as campaign_map
    on last_touch.attributed_campaign = campaign_map.campaign_name
left join {{ ref('dim_user') }} as users
    on
        purchases.user_pseudo_id = users.user_pseudo_id
        and purchases.purchase_date between users.valid_from and users.valid_to
