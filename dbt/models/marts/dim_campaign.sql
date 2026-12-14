-- One row per campaign in the seed, with when it was first and last seen in spend and in sessions.
with spend as (
    select
        campaign_id,
        min(cost_date) as first_spend_date,
        max(cost_date) as last_spend_date
    from {{ ref('stg_ads__cost') }}
    group by campaign_id
),

sessions as (
    select
        campaign as campaign_name,
        min(session_date) as first_session_date,
        max(session_date) as last_session_date
    from {{ ref('int_sessions') }}
    group by campaign
)

select
    campaign_map.campaign_id,
    campaign_map.campaign_name,
    campaign_map.channel,
    campaign_map.is_paid,
    spend.first_spend_date,
    spend.last_spend_date,
    sessions.first_session_date,
    sessions.last_session_date
from {{ ref('campaign_map') }} as campaign_map
left join spend
    on campaign_map.campaign_id = spend.campaign_id
left join sessions
    on campaign_map.campaign_name = sessions.campaign_name
