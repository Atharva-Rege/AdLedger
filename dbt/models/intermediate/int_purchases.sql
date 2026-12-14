-- One row per order. GA4 exports can repeat a purchase event, and the obfuscated sample
-- masks many transaction ids as '(not set)', so orders without a usable id get a
-- surrogate key from user + timestamp instead of collapsing into one giant order.
with purchases as (
    select
        *,
        case
            when transaction_id is null or transaction_id in ('', '(not set)')
                then to_hex(md5(concat(user_pseudo_id, '|', cast(unix_micros(event_ts) as string))))
            else transaction_id
        end as order_id
    from {{ ref('stg_ga4__events') }}
    where event_name = 'purchase'
)

select
    order_id,
    transaction_id,
    user_pseudo_id,
    session_key,
    event_ts as purchase_ts,
    event_dt as purchase_date,
    coalesce(purchase_revenue_in_usd, 0) as revenue_usd,
    device_category,
    country
from purchases
where true  -- BigQuery wants a WHERE, GROUP BY or HAVING next to QUALIFY
qualify row_number() over (partition by order_id order by event_ts, session_key) = 1
