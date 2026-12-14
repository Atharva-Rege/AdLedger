-- Looker Studio page 3. One row per source per day: rows, last load time, and
-- quarantined rows by reason. Test pass rate comes from rpt_dq_test_pass_rate.
with ads as (
    select
        cost_date as date_day,
        'ads_cost' as source_name,
        count(*) as row_count,
        max(ingested_at) as last_loaded_at
    from {{ source('raw', 'ads_cost') }}
    where cost_date >= date_sub(current_date(), interval {{ var('lookback_days') }} day)
    group by cost_date
),

ga4 as (
    select
        event_dt as date_day,
        'ga4_events' as source_name,
        count(*) as row_count,
        max(event_ts) as last_loaded_at
    from {{ source('raw', 'ga4_events') }}
    where event_dt >= date_sub(current_date(), interval {{ var('lookback_days') }} day)
    group by event_dt
),

quarantine as (
    select
        landing_date as date_day,
        countif(dq_reason = 'bad_date') as quarantined_bad_date,
        countif(dq_reason = 'null_campaign') as quarantined_null_campaign,
        countif(dq_reason = 'negative_clicks') as quarantined_negative_clicks,
        countif(dq_reason = 'clicks_gt_impressions') as quarantined_clicks_gt_impressions,
        countif(dq_reason = 'bad_hour') as quarantined_bad_hour,
        countif(dq_reason = 'missing_fx_rate') as quarantined_missing_fx_rate,
        count(*) as quarantined_total
    from {{ source('raw', 'ads_cost_quarantine') }}
    group by landing_date
)

select
    sources.*,
    quarantine.* except (date_day),
    timestamp_diff(current_timestamp(), max(sources.last_loaded_at) over (partition by sources.source_name), hour)
        as source_staleness_hours
from (
    select * from ads
    union all
    select * from ga4
) as sources
left join quarantine
    on sources.date_day = quarantine.date_day and sources.source_name = 'ads_cost'
