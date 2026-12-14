-- Phase 1: exploring the GA4 public sample like an analyst.
-- Each query is named with "-- name:"; `python -m loaders.profile_ga4` runs them all
-- (dry run first, to print bytes scanned) and writes docs/results/ga4_exploration.md.
-- Table: bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_* (Nov 2020 - Jan 2021)

-- name: event_mix
select event_name, count(*) as n
from `bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_*`
where _table_suffix between '20201101' and '20210131'
group by 1
order by 2 desc;

-- name: campaign_medium_by_event
-- Note: in this export session_start events carry no campaign/medium params at all;
-- they ride on page_view, user_engagement, scroll, ... So sessions take the first
-- non-null value from any of their events (see dbt/models/intermediate/int_sessions.sql).
select
  (select value.string_value from unnest(event_params) where key = 'campaign') as campaign,
  (select value.string_value from unnest(event_params) where key = 'medium') as medium,
  count(*) as events,
  count(distinct user_pseudo_id) as users
from `bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_*`
where _table_suffix between '20201101' and '20210131'
group by 1, 2
order by 3 desc;

-- name: totals
select
  count(*) as events,
  count(distinct user_pseudo_id) as users,
  count(distinct concat(user_pseudo_id, '-', cast(
    (select value.int_value from unnest(event_params) where key = 'ga_session_id') as string))) as sessions,
  countif(event_name = 'purchase') as purchase_events,
  count(distinct if(event_name = 'purchase', ecommerce.transaction_id, null)) as distinct_transaction_ids,
  round(sum(if(event_name = 'purchase', ecommerce.purchase_revenue_in_usd, 0)), 2) as purchase_revenue_usd
from `bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_*`
where _table_suffix between '20201101' and '20210131';

-- name: transaction_id_quality
-- purchases can repeat in GA4 exports, and the obfuscated sample masks many ids
select
  coalesce(ecommerce.transaction_id, 'NULL') as transaction_id,
  count(*) as purchase_events
from `bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_*`
where _table_suffix between '20201101' and '20210131'
  and event_name = 'purchase'
group by 1
order by 2 desc
limit 10;

-- name: device_and_country
select device.category as device_category, geo.country, count(distinct user_pseudo_id) as users
from `bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_*`
where _table_suffix between '20201101' and '20210131'
group by 1, 2
order by 3 desc
limit 15;

-- name: roas_prototype
-- The analyst prototype: revenue by session campaign per day. This query became the
-- tested production mart dbt/models/marts/fct_campaign_daily.sql (with real
-- attribution, spend, and reconciliation tests on top).
with sessions as (
  select
    user_pseudo_id,
    (select value.int_value from unnest(event_params) where key = 'ga_session_id') as ga_session_id,
    any_value((select value.string_value from unnest(event_params) where key = 'campaign')) as campaign
  from `bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_*`
  where _table_suffix between '20210101' and '20210131'
  group by 1, 2
),
purchases as (
  select
    parse_date('%Y%m%d', event_date) as dt,
    user_pseudo_id,
    (select value.int_value from unnest(event_params) where key = 'ga_session_id') as ga_session_id,
    ecommerce.purchase_revenue_in_usd as revenue
  from `bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_*`
  where _table_suffix between '20210101' and '20210131'
    and event_name = 'purchase'
)
select p.dt, coalesce(s.campaign, '(not set)') as campaign, count(*) as orders, round(sum(p.revenue), 2) as revenue
from purchases as p
left join sessions as s using (user_pseudo_id, ga_session_id)
group by 1, 2
order by 1, 4 desc;
