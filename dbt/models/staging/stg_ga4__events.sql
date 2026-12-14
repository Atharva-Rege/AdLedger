-- One row per GA4 event, with the event_params we need flattened out of the nested array.
-- Rename and type only; no business logic here.
select
    event_dt,
    event_ts,
    event_name,
    user_pseudo_id,
    (select ep.value.int_value from unnest(event_params) as ep where ep.key = 'ga_session_id') as ga_session_id,
    (select ep.value.int_value from unnest(event_params) as ep where ep.key = 'ga_session_number')
        as ga_session_number,
    (select ep.value.string_value from unnest(event_params) as ep where ep.key = 'source') as source,
    (select ep.value.string_value from unnest(event_params) as ep where ep.key = 'medium') as medium,
    (select ep.value.string_value from unnest(event_params) as ep where ep.key = 'campaign') as campaign,
    (select ep.value.string_value from unnest(event_params) as ep where ep.key = 'page_location') as page_location,
    ecommerce.transaction_id,
    ecommerce.purchase_revenue_in_usd,
    device.category as device_category,
    geo.country,
    concat(
        user_pseudo_id, '-',
        cast((select ep.value.int_value from unnest(event_params) as ep where ep.key = 'ga_session_id') as string)
    ) as session_key
from {{ source('raw', 'ga4_events') }}
where event_dt >= date_sub(current_date(), interval {{ var('lookback_days') }} day)
