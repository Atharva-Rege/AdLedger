{{ config(
    partition_by={'field': 'session_date', 'data_type': 'date'},
    cluster_by=['campaign_id', 'device_category']
) }}

-- One row per session, with the user version valid on the session date.
select
    sessions.session_key,
    sessions.user_pseudo_id,
    users.user_sk,
    sessions.session_date,
    sessions.session_start_ts,
    sessions.session_end_ts,
    timestamp_diff(sessions.session_end_ts, sessions.session_start_ts, second) as session_duration_seconds,
    sessions.pageviews,
    sessions.events,
    sessions.source,
    sessions.medium,
    sessions.campaign as campaign_name,
    campaign_map.campaign_id,
    sessions.device_category,
    sessions.country,
    sessions.converted,
    sessions.ga_session_number,
    coalesce(sessions.ga_session_number = 1, false) as is_new_user
from {{ ref('int_sessions') }} as sessions
left join {{ ref('campaign_map') }} as campaign_map
    on sessions.campaign = campaign_map.campaign_name
left join {{ ref('dim_user') }} as users
    on
        sessions.user_pseudo_id = users.user_pseudo_id
        and sessions.session_date between users.valid_from and users.valid_to
