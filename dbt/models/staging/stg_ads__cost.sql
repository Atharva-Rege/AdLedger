-- Cleaned ads cost with the campaign name and channel from the seed. Spark already
-- deduplicated, validated, and converted to USD; this layer only renames and enriches.
select
    cost.cost_date,
    cost.hour,
    cost.account_id,
    cost.campaign_id,
    campaign_map.campaign_name,
    campaign_map.channel,
    cost.ad_group_id,
    cost.keyword_id,
    cost.device,
    cost.impressions,
    cost.clicks,
    cost.conversions,
    cost.cost_amount,
    cost.currency_code,
    cost.usd_rate,
    cost.cost_usd,
    cost.ingested_at
from {{ source('raw', 'ads_cost') }} as cost
left join {{ ref('campaign_map') }} as campaign_map
    on cost.campaign_id = campaign_map.campaign_id
where cost.cost_date >= date_sub(current_date(), interval {{ var('lookback_days') }} day)
