# Data dictionary

Generated from the dbt YAML by `scripts/build_data_dictionary.py`. Grain and keys per table are in [design_doc.md](design_doc.md#5-data-model).

## `int_sessions` (model, intermediate)

One row per GA4 session with session-scoped traffic source, device, country and conversion flag.

| column | description |
|---|---|
| `session_key` | user_pseudo_id + '-' + ga_session_id. |
| `user_pseudo_id` | Customer key. |
| `ga_session_id` | GA4 session id. |
| `ga_session_number` | GA4 session ordinal for the user. |
| `session_date` | Date of the first event in the session. |
| `session_start_ts` | First event timestamp. |
| `session_end_ts` | Last event timestamp. |
| `pageviews` | page_view events in the session. |
| `events` | All events in the session. |
| `source` | First non-null source in the session. |
| `medium` | First non-null medium, '(none)' if never set. |
| `campaign` | First non-null campaign, '(not set)' if never set. |
| `device_category` | First non-null device category. |
| `country` | First non-null country. |
| `converted` | True if the session has a purchase event. |

## `int_purchases` (model, intermediate)

One row per order, deduplicated from GA4 purchase events.

| column | description |
|---|---|
| `order_id` | transaction_id, or a surrogate from user + timestamp when the id is masked. |
| `transaction_id` | Raw GA4 transaction id. |
| `user_pseudo_id` | Customer key. |
| `session_key` | Session the purchase happened in. |
| `purchase_ts` | Purchase timestamp. |
| `purchase_date` | Purchase date. |
| `revenue_usd` | Order revenue in USD (0 when GA4 reports null). |
| `device_category` | Device on the purchase event. |
| `country` | Country on the purchase event. |

## `int_attribution_touchpoints` (model, intermediate)

Every non-direct session of the same user in the attribution window before a purchase.

| column | description |
|---|---|
| `order_id` | Order the session can earn credit for. |
| `session_key` | Qualifying session. |
| `session_start_ts` | Session start. |
| `source` | Session source. |
| `medium` | Session medium (never (none) or (direct)). |
| `campaign` | Session campaign. |

## `int_attribution_last_touch` (model, intermediate)

Last non-direct touch attribution, one row per order; unmatched orders fall back to (direct).

| column | description |
|---|---|
| `order_id` | Order. |
| `user_pseudo_id` | Customer key. |
| `purchase_ts` | Purchase timestamp. |
| `purchase_date` | Purchase date. |
| `revenue_usd` | Full order revenue, credited to one campaign. |
| `attributed_session_key` | Winning session, null for the direct fallback. |
| `attributed_session_start_ts` | Start of the winning session. |
| `attributed_campaign` | Campaign credited with the order. |
| `is_direct_fallback` | True when no qualifying session existed. |

## `int_attribution_linear` (model, intermediate)

Linear attribution, one row per order and touchpoint, credit split equally.

| column | description |
|---|---|
| `order_id` | Order. |
| `user_pseudo_id` | Customer key. |
| `purchase_ts` | Purchase timestamp. |
| `purchase_date` | Purchase date. |
| `order_revenue_usd` | Full order revenue. |
| `attributed_session_key` | Touchpoint session, null for the direct fallback. |
| `attributed_campaign` | Campaign of the touchpoint. |
| `credit` | Share of the order, 1 / number of touchpoints. |
| `attributed_revenue_usd` | order_revenue_usd * credit. |

## `dim_date` (model, marts)

Calendar for the lookback window.

| column | description |
|---|---|
| `date_day` | Calendar date (primary key). |
| `year` | Year. |
| `month` | Month number. |
| `day_of_month` | Day of month. |
| `day_name` | Weekday name. |
| `is_weekend` | Saturday or Sunday. |
| `week_start` | Monday of the ISO week. |
| `month_start` | First day of the month. |

## `dim_campaign` (model, marts)

One row per campaign from the seed, with first and last seen dates in spend and in sessions.

| column | description |
|---|---|
| `campaign_id` | Campaign key. |
| `campaign_name` | Campaign name as it appears in GA4. |
| `channel` | Marketing channel. |
| `is_paid` | True if the campaign has ad spend. |
| `first_spend_date` | First date with ad spend. |
| `last_spend_date` | Last date with ad spend. |
| `first_session_date` | First date with a GA4 session. |
| `last_session_date` | Last date with a GA4 session. |

## `dim_user` (model, marts)

Customer dimension, SCD Type 2 on device_category and country. A new version starts on any day the latest device or country differs from the previous active day. Rebuilt in full from daily snapshots with window functions (no MERGE on the sandbox).

| column | description |
|---|---|
| `user_sk` | Surrogate key, md5(user_pseudo_id | version). |
| `user_pseudo_id` | Natural key. |
| `version` | 1 for the first version, incrementing on each change. |
| `device_category` | Device in this version. |
| `country` | Country in this version. |
| `valid_from` | First day this version applies. |
| `valid_to` | Last day this version applies, 9999-12-31 for the current version. |
| `is_current` | True for the latest version of each user. |
| `last_seen_in_version` | Last active day within the version. |

## `fct_sessions` (model, marts)

One row per session with campaign, device, country, and the user version valid that day.

| column | description |
|---|---|
| `session_key` | Session key. |
| `user_pseudo_id` | Customer natural key. |
| `user_sk` | dim_user version valid on session_date. |
| `session_date` | Session date (partition column). |
| `session_start_ts` | Session start. |
| `session_end_ts` | Session end. |
| `session_duration_seconds` | End minus start. |
| `pageviews` | Page views in the session. |
| `events` | Events in the session. |
| `source` | Session source. |
| `medium` | Session medium. |
| `campaign_name` | Session campaign name. |
| `campaign_id` | Campaign key from the seed (null if the name is not in the seed). |
| `device_category` | Session device. |
| `country` | Session country. |
| `converted` | Session had a purchase. |
| `ga_session_number` | GA4 session ordinal for the user. |
| `is_new_user` | True for a user's first-ever session. |

## `fct_orders` (model, marts)

One row per order with last-touch campaign and the customer version valid on the order date.

| column | description |
|---|---|
| `order_id` | Order key. |
| `transaction_id` | GA4 transaction id. |
| `user_pseudo_id` | Customer natural key. |
| `user_sk` | dim_user version valid on purchase_date. |
| `purchase_date` | Order date (partition column). |
| `purchase_ts` | Order timestamp. |
| `revenue_usd` | Order revenue in USD. |
| `session_key` | Session the order happened in. |
| `last_touch_campaign_name` | Campaign credited by last-touch attribution. |
| `last_touch_campaign_id` | Campaign key, 'unmapped' if the name is missing from the seed. |
| `is_direct_fallback` | No qualifying non-direct session in the window. |
| `user_device_category` | Customer device as of the order date. |
| `user_country` | Customer country as of the order date. |
| `is_first_order_in_window` | First order of the user inside the lookback window. |

## `fct_campaign_daily` (model, marts)

The single source of truth for ads performance: one row per campaign per day with impressions, clicks, spend (USD), last-touch and linear revenue and orders, and ROAS.

| column | description |
|---|---|
| `date_day` | Date (partition column). |
| `campaign_id` | Campaign key ('unmapped' if GA4 has a campaign the seed does not). |
| `campaign_name` | Campaign name. |
| `channel` | Channel. |
| `is_paid` | Campaign buys ads. |
| `impressions` | Ad impressions. |
| `clicks` | Ad clicks. |
| `ads_conversions` | Conversions as reported by Ads (not used for ROAS). |
| `spend_usd` | Ad spend in USD. |
| `orders_last_touch` | Orders credited by last-touch. |
| `revenue_last_touch_usd` | Revenue credited by last-touch. |
| `orders_linear` | Fractional orders credited by linear attribution. |
| `revenue_linear_usd` | Revenue credited by linear attribution. |
| `roas_last_touch` | revenue_last_touch_usd / spend_usd, null when there is no spend. |
| `roas_linear` | revenue_linear_usd / spend_usd, null when there is no spend. |

## `rpt_campaign_performance` (model, reporting)

fct_campaign_daily in long format (one row per attribution model) for the Looker Studio campaign page.

| column | description |
|---|---|
| `date_day` | Date. |
| `campaign_id` | Campaign key. |
| `campaign_name` | Campaign name. |
| `channel` | Channel. |
| `is_paid` | Paid campaign. |
| `attribution_model` | last_touch or linear; drives the dashboard toggle. |
| `impressions` | Ad impressions. |
| `clicks` | Ad clicks. |
| `spend_usd` | Spend in USD. |
| `orders` | Orders under the model. |
| `revenue_usd` | Revenue under the model. |
| `roas` | Revenue / spend under the model. |

## `rpt_customer_orders` (model, reporting)

Orders with customer attributes as of the order date and new vs returning flag, for the customer page.

| column | description |
|---|---|
| `order_id` | Order key. |
| `purchase_date` | Order date. |
| `revenue_usd` | Revenue. |
| `last_touch_campaign_name` | Last-touch campaign. |
| `device_category` | Customer device as of the order date. |
| `country` | Customer country as of the order date. |
| `user_version` | dim_user version used. |
| `user_type` | new or returning, from the GA4 session number of the order's session. |

## `rpt_data_health` (model, reporting)

Rows, latest load time, staleness and quarantined rows by reason per source per day, for the data health page.

| column | description |
|---|---|
| `date_day` | Date. |
| `source_name` | ads_cost or ga4_events. |
| `row_count` | Rows in the raw table for the day. |
| `last_loaded_at` | Latest ingested_at (ads) or event_ts (GA4) for the day. |
| `quarantined_bad_date` | Rows rejected for an unparseable date (landing date). |
| `quarantined_null_campaign` | Rows rejected for a missing campaign. |
| `quarantined_negative_clicks` | Rows rejected for negative clicks. |
| `quarantined_clicks_gt_impressions` | Rows rejected for clicks above impressions. |
| `quarantined_bad_hour` | Rows rejected for an hour outside 0..23. |
| `quarantined_missing_fx_rate` | Rows rejected because no FX rate existed. |
| `quarantined_total` | All quarantined rows for the landing date. |
| `source_staleness_hours` | Hours since the newest row of the source. |

## `rpt_dq_test_pass_rate` (model, reporting)

Test pass rate per dbt run, from dq.test_results.

| column | description |
|---|---|
| `run_id` | dbt invocation id. |
| `run_started_at` | Run start. |
| `tests` | Tests in the run. |
| `passed` | Passing tests. |
| `warned` | Tests with warnings. |
| `failed` | Failing or erroring tests. |
| `pass_rate` | passed / tests. |

## `raw.ga4_events` (source)

Copy of bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_* with event dates shifted so the data ends yesterday (loaders/copy_ga4.py). One row per GA4 event, nested event_params, items, device, geo, ecommerce.

| column | description |
|---|---|
| `event_dt` | Rebased event date (partition column). |
| `event_ts` | Rebased event timestamp. |

## `raw.ads_cost` (source)

Cleaned synthetic Google Ads cost, one row per date/hour/account/campaign/ad group/keyword/device.

| column | description |
|---|---|
| `cost_date` | Date the cost was incurred (partition column). |
| `ingested_at` | Delivery time of the winning version of the row. |

## `raw.ads_cost_load_metrics` (source)

Per-date row counts written by the Spark job, loaded next to each ads_cost partition.

## `raw.ads_cost_quarantine` (source)

Rows rejected by Spark validation rules, by landing file date and dq_reason.

## `dq.test_results` (source)

One row per dbt test per run.

## `stg_ga4__events` (model, staging)

One row per GA4 event in the lookback window, with the event_params we use flattened out.

| column | description |
|---|---|
| `event_dt` | Rebased event date. |
| `event_ts` | Rebased event timestamp (UTC). |
| `event_name` | GA4 event name (page_view, session_start, purchase, ...). |
| `user_pseudo_id` | GA4 pseudonymous device/browser id; our customer key. |
| `ga_session_id` | Session id from event_params; unique only within a user. |
| `ga_session_number` | GA4 count of sessions for this user, 1 for a first-ever session. |
| `source` | Traffic source from event_params. |
| `medium` | Traffic medium from event_params. |
| `campaign` | Campaign name from event_params; joins to campaign_map.campaign_name. |
| `page_location` | Page URL. |
| `transaction_id` | Ecommerce transaction id on purchase events ('(not set)' when masked). |
| `purchase_revenue_in_usd` | Purchase revenue in USD on purchase events. |
| `device_category` | desktop, mobile or tablet. |
| `country` | Country from GA4 geo. |
| `session_key` | user_pseudo_id + '-' + ga_session_id; null when the event has no session id. |

## `stg_ads__cost` (model, staging)

Cleaned Google Ads cost (synthetic) with campaign name and channel from the seed. Grain is date, hour, account, campaign, ad group, keyword, device.

| column | description |
|---|---|
| `cost_date` | Date the cost was incurred. |
| `hour` | Hour of day, 0 to 23. |
| `account_id` | Google Ads account (one currency per account). |
| `campaign_id` | Ads campaign id; joins to campaign_map. |
| `campaign_name` | Campaign name from the seed. Null means the campaign is missing from campaign_map. |
| `channel` | Marketing channel from the seed. |
| `ad_group_id` | Ad group id. |
| `keyword_id` | Keyword id. |
| `device` | mobile, desktop or tablet. |
| `impressions` | Ad impressions. |
| `clicks` | Ad clicks. |
| `conversions` | Conversions as reported by Ads (fractional, like the real API). |
| `cost_amount` | Cost in the account currency. |
| `currency_code` | Account currency (USD or INR). |
| `usd_rate` | USD per unit of currency_code on cost_date. |
| `cost_usd` | cost_amount * usd_rate, the one definition of spend. |
| `ingested_at` | Delivery time of the winning row version. |

## `campaign_map` (seed, seeds)

Hand-curated from the Phase 1 exploration (docs/results/ga4_exploration.md): every campaign value seen in GA4 event_params (they are on page_view etc., not on session_start), its id in the (synthetic) Ads account, channel and whether it buys ads. The ads generator creates spend only for is_paid = true.

| column | description |
|---|---|
| `campaign_name` | Campaign value as it appears in GA4 event_params. |
| `campaign_id` | Ads campaign id. |
| `channel` | Marketing channel. |
| `is_paid` | True if the campaign has ad spend. |

## `fx_rates` (seed, seeds)

Synthetic daily USD rates (USD = 1, INR random walk) written by the ads generator. Not real market data.

| column | description |
|---|---|
| `date` | Rate date. |
| `currency` | ISO currency code. |
| `usd_rate` | USD per unit of currency. |
