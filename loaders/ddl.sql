-- Run by `python -m loaders.setup_bigquery`. Everything here is DDL, which the
-- BigQuery sandbox allows (it does not allow DML: INSERT, UPDATE, DELETE, MERGE).
-- Raw tables are written only by load jobs that overwrite one partition at a time.

create table if not exists `{project}.{raw}.ads_cost` (
  cost_date date options (description = 'date the cost was incurred (account time zone)'),
  hour int64,
  account_id string,
  campaign_id string,
  ad_group_id string,
  keyword_id string,
  device string,
  impressions int64,
  clicks int64,
  conversions float64,
  cost_amount numeric options (description = 'cost in account currency'),
  currency_code string,
  usd_rate float64,
  cost_usd numeric,
  ingested_at timestamp options (description = 'when the winning version of the row was delivered')
)
partition by cost_date
cluster by campaign_id, device
options (description = 'Cleaned Google Ads cost (synthetic), one row per date/hour/keyword/device. Written by spark_jobs.clean_ads_cost + loaders.load_partition.');

create table if not exists `{project}.{raw}.ads_cost_load_metrics` (
  cost_date date,
  written_rows int64 options (description = 'rows Spark wrote for this date in its latest run'),
  spend_usd numeric,
  spark_run_ds date options (description = 'run date of the Spark job that produced the partition'),
  loaded_at timestamp
)
partition by cost_date
options (description = 'Per-date counts from the Spark metrics file, used by the row-count reconciliation test.');

create table if not exists `{project}.{raw}.ads_cost_quarantine` (
  cost_date date,
  hour int64,
  account_id string,
  campaign_id string,
  ad_group_id string,
  keyword_id string,
  device string,
  impressions int64,
  clicks int64,
  conversions float64,
  cost_amount numeric,
  currency_code string,
  ingested_at timestamp,
  dq_reason string,
  landing_date date
)
partition by landing_date
cluster by dq_reason
options (description = 'Rows rejected by the Spark validation rules, by landing file date and reason.');

create table if not exists `{project}.{dq}.test_results` (
  run_id string options (description = 'dbt invocation_id'),
  invocation_started_at timestamp,
  unique_id string,
  test_name string,
  attached_node string,
  severity string,
  status string,
  failures int64,
  message string,
  execution_time_seconds float64,
  published_at timestamp
)
partition by date(invocation_started_at)
options (description = 'One row per dbt test per run, appended by loaders.publish_dq_results.');
