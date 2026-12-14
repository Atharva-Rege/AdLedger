-- Every session that can earn credit for a purchase: same user, started at or before
-- the purchase, inside the attribution window, and not direct traffic.
-- Shared by the last-touch and linear models so both use one definition of a touchpoint.
select
    purchases.order_id,
    sessions.session_key,
    sessions.session_start_ts,
    sessions.source,
    sessions.medium,
    sessions.campaign
from {{ ref('int_purchases') }} as purchases
inner join {{ ref('int_sessions') }} as sessions
    on
        purchases.user_pseudo_id = sessions.user_pseudo_id
        and purchases.purchase_ts >= sessions.session_start_ts
        and sessions.session_start_ts
        >= timestamp_sub(purchases.purchase_ts, interval {{ var('attribution_window_days') }} day)
        and sessions.medium not in ('(none)', '(direct)')
