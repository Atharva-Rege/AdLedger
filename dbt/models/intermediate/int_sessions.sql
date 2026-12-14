-- One row per GA4 session (user_pseudo_id + ga_session_id). Session-level traffic source
-- is the first non-null value seen in the session, which is how GA4 itself scopes it.
select
    session_key,
    user_pseudo_id,
    ga_session_id,
    min(ga_session_number) as ga_session_number,
    min(event_dt) as session_date,
    min(event_ts) as session_start_ts,
    max(event_ts) as session_end_ts,
    countif(event_name = 'page_view') as pageviews,
    count(*) as events,
    array_agg(source ignore nulls order by event_ts limit 1)[safe_offset(0)] as source,
    coalesce(array_agg(medium ignore nulls order by event_ts limit 1)[safe_offset(0)], '(none)') as medium,
    coalesce(array_agg(campaign ignore nulls order by event_ts limit 1)[safe_offset(0)], '(not set)') as campaign,
    array_agg(device_category ignore nulls order by event_ts limit 1)[safe_offset(0)] as device_category,
    array_agg(country ignore nulls order by event_ts limit 1)[safe_offset(0)] as country,
    countif(event_name = 'purchase') > 0 as converted
from {{ ref('stg_ga4__events') }}
where ga_session_id is not null
group by session_key, user_pseudo_id, ga_session_id
