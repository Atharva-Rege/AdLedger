# AdLedger design doc

**Status:** implemented · **Author:** Atharva Rege · **Reviewers:** (self-review via PRs)

## 1. Context and goals

Marketing asks "what did we spend, what did it bring back, and which campaigns are worth it?"
Today those answers come from two systems that disagree: the ads platform reports spend, the web
analytics export reports orders and revenue. AdLedger builds **one tested definition** of spend,
revenue and ROAS, reconciled back to the raw data, on Google's stack.

Goals:

1. A layered BigQuery warehouse (raw → staging → intermediate → marts) with a star schema whose
   facts reconcile to raw: `fct_campaign_daily` spend equals `raw.ads_cost` cost every day, and
   attributed revenue equals total order revenue.
2. A customer dimension with history (SCD Type 2) so orders keep the attributes the customer had
   when they bought.
3. Idempotent daily runs and backfills: rerunning any day changes 0 rows.
4. Data quality as a feature: tests block bad data, results are stored and charted, failures get a
   drafted root-cause note.
5. Stay at ₹0: everything runs inside the BigQuery sandbox and free tools.

## 2. Non-goals

- Real-time or streaming (the sandbox has no streaming inserts; the use case is daily reporting).
- Real Google Ads API access. Ads data is not public, so it is synthesized with the real API's
  quirks (see §3). The README says so plainly.
- Multi-touch models beyond last-touch and linear (data-driven attribution needs far more data).

## 3. Data sources and their quirks

| Source | What it is | Quirks we handle |
|---|---|---|
| `bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_*` | Real GA4 export of the Google Merchandise Store, Nov 2020 – Jan 2021, one table per day | Nested `event_params` (key/value array), `items` array, `device`/`geo`/`ecommerce` structs; session scoping only via `ga_session_id` in params; repeated purchase events; obfuscated values like `<Other>`, `(data deleted)`, `(not set)` transaction ids |
| Synthetic Google Ads cost (`generator/`) | Hourly rows per account, campaign, ad group, keyword, device | Exact duplicates (2%), **late restatements** of the previous 3 days (10% of rows, later `ingested_at`), bad rows (0.5%: null campaign, negative clicks, unparseable date, clicks > impressions), **schema drift** on day 30 (`cost` → `cost_micros`, `currency` → `customer_currency_code`, as in the real API), mixed USD/INR accounts |
| `fx_rates` seed | Daily USD rate per currency | Synthetic random walk around 83.5 INR/USD; labelled synthetic |
| `campaign_map` seed | GA4 campaign name → campaign id, channel, is_paid | Curated from the Phase 1 exploration (`docs/exploration.sql`) |

Spend is scaled by real GA4 sessions per campaign-day (`make cache-sessions`), so ROAS moves with
real traffic instead of noise.

## 4. Architecture and data flow

![architecture](architecture.png)

1. `loaders/copy_ga4.py` copies the last 56 days of the GA4 sample into `raw.ga4_events` with a
   single CTAS, shifting every date by `offset_days` so the data ends yesterday. The same offset
   (in `config/rebase.json`) drives the ads generator, so both sources share a calendar.
2. The generator writes `landing/ads_cost/{v1|v2}/dt=D/part-0.csv.gz` per landing day.
3. `spark_jobs/clean_ads_cost.py --ds D` reprocesses the window **D-3..D**: explicit schemas
   (`enforceSchema=false`, so a renamed header fails loudly), validation with a reason per bad row
   into a quarantine, `row_number()` over the natural key ordered by `ingested_at desc` (latest
   restatement wins, duplicates collapse), broadcast join to FX, one Parquet file per date with
   dynamic partition overwrite, and a metrics file with counts per stage. It reads landing files
   D-3..D+3 that exist, so rerunning an old day still sees restatements that arrived later.
4. `loaders/load_partition.py` loads each date with a load job, `WRITE_TRUNCATE` on
   `raw.ads_cost$YYYYMMDD`, which replaces exactly one partition. It also loads Spark's written
   count into `raw.ads_cost_load_metrics` and the quarantine into `raw.ads_cost_quarantine`, and
   refuses to continue if BigQuery's output row count differs from Spark's.
5. `dbt build` rebuilds staging/intermediate views and mart tables, then runs 71 tests.
   `loaders/publish_dq_results.py` appends one row per test to `dq.test_results`.
6. On failure, `triage/triage_agent.py` collects failing tests, compiled SQL, sampled failing rows,
   lineage and Spark metrics, asks an LLM for a structured diagnosis, and writes a note (optionally
   a GitHub issue).
7. Airflow (`airflow/dags/adledger_daily.py`) runs steps 2–6 daily with `catchup=True`,
   `max_active_runs=1`, retries, and a `LatestOnlyOperator` so a 56-day backfill runs dbt once.

## 5. Data model

Layers and materializations:

| Layer | Models | Materialization | Why |
|---|---|---|---|
| staging | `stg_ga4__events`, `stg_ads__cost` | view | rename/type only; always current |
| intermediate | `int_sessions`, `int_purchases`, `int_attribution_touchpoints`, `int_attribution_last_touch`, `int_attribution_linear` | view | reusable business logic, one definition of a touchpoint |
| marts | `fct_campaign_daily`, `fct_orders`, `fct_sessions`, `dim_user`, `dim_campaign`, `dim_date` | table, partitioned + clustered | what dashboards query |
| reporting | `rpt_campaign_performance`, `rpt_customer_orders`, `rpt_data_health`, `rpt_dq_test_pass_rate` | view | Looker-shaped (e.g. long format for the attribution toggle) |

Star schema and grain:

| Table | Grain | Keys | Partition / cluster |
|---|---|---|---|
| `fct_campaign_daily` | campaign × day | `(date_day, campaign_id)` → `dim_date`, `dim_campaign` | `date_day` / `campaign_id` |
| `fct_orders` | order | `order_id`; `user_sk` → `dim_user` (as of order date); `last_touch_campaign_id` → `dim_campaign` | `purchase_date` / `last_touch_campaign_id` |
| `fct_sessions` | session | `session_key`; `user_sk` (as of session date); `campaign_id` | `session_date` / `campaign_id, device_category` |
| `dim_user` | user × version | `user_sk = md5(user_pseudo_id | version)`; `valid_from`, `valid_to`, `is_current` | — |
| `dim_campaign` | campaign | `campaign_id` | — |
| `dim_date` | day | `date_day` | — |
| `raw.ads_cost` | date × hour × account × campaign × ad group × keyword × device | natural key (tested unique) | `cost_date` / `campaign_id, device` |

`fct_campaign_daily` takes the union of keys from spend, last-touch revenue and linear revenue (a
full outer join in effect), so a campaign with spend but no orders and revenue from unpaid channels
both appear. Revenue whose GA4 campaign is missing from the seed is kept under `campaign_id =
'unmapped'`, which keeps totals reconciling and makes the relationships test fail loudly.

**SCD2 without MERGE.** `dim_user` takes one snapshot per user per active day (latest device and
country), flags days where the JSON of the tracked attributes differs from the previous snapshot,
numbers versions with a running sum of flags, then collapses each version and derives `valid_to`
with `lead()`. A full rebuild over ~56 days of one store's users takes seconds.

## 6. Alternatives considered

| Decision | Chosen | Alternative | Why |
|---|---|---|---|
| Where to clean ads data | Spark before the warehouse (ETL) | All in BigQuery SQL (ELT) | Raw files are messy (two schemas, bad rows, duplicates); schema enforcement and quarantine belong before data lands. Spark also scales to the full hourly volume without BigQuery storage. Business logic (attribution, SCD2, ROAS) stays in SQL where analysts can read it. |
| Incremental strategy | Full rebuilds (`table`), partition-overwrite loads | dbt `incremental` with MERGE | The sandbox forbids DML. At 100x we switch to `insert_overwrite` incrementals on the date partition (still idempotent) and MERGE only for `dim_user`. |
| SCD2 | Window functions over daily snapshots | dbt snapshots | Snapshots need MERGE; window functions also rebuild history deterministically, so a logic fix reapplies to all of history. Snapshots win when the source does not keep history (GA4 export does). |
| Attribution | Last non-direct touch + linear, both shipped | Last-touch only | Showing both side by side is what makes the ROAS discussion honest; the dashboard toggles between them. Both reconcile to total revenue. |
| Reprocessing | Window ds-3..ds | Reprocess everything daily | Restatements touch at most 3 days; rewriting 4 partitions is cheap and keeps reruns idempotent. |
| dbt in backfills | Once, at the latest interval | Every interval | The sandbox has 1 TB/month of queries; marts are full rebuilds, so per-day builds would repeat identical work 56 times. |

## 7. Data quality strategy

Tests are layered from cheap and local to cross-system:

1. **Spark validation**: rule-based quarantine with a reason per row; counts per stage in
   `metrics/ds=D/counts.json`; unit tests for each rule, dedupe, restatements, v1/v2 parity,
   idempotency.
2. **Loader guard**: BigQuery output rows must equal Spark's written rows or the load fails.
3. **dbt generic tests**: `unique`/`not_null` on every key, `relationships` facts → dims,
   `accepted_values` on device, currency, channel, and `expression_is_true` for `clicks <=
   impressions`, non-negative spend, plausible FX rates.
4. **Reconciliation (singular)**: mart spend = raw cost per day; attributed revenue (both models
   and the mart) = `int_purchases` revenue; raw row counts = Spark written counts per date; the FX
   rate Spark applied = the seed rate.
5. **SCD2**: one current row per user; no overlapping validity ranges.
6. **Freshness and volume**: source freshness on `ingested_at`; a warn-level test for days more than
   3σ from the trailing 7-day mean; an error-level test when quarantine exceeds 2% of a day.
7. **Observability**: every test result lands in `dq.test_results`, and `rpt_dq_test_pass_rate` exposes the pass rate per run to a dashboard.
8. **Triage**: failures produce a drafted root-cause note. It is evaluated on 10 injected faults
   (`triage/fault_injection/`) and scored on layer and cause; the rule-based baseline is scored the
   same way.

## 8. Sandbox constraints and how production would differ

| Constraint | Here | Production |
|---|---|---|
| No DML | `table`/`view` only; load jobs with `WRITE_TRUNCATE` on a partition decorator | `insert_overwrite` incrementals, MERGE for SCD2 |
| 60-day expiration | Rebase dates to end yesterday, keep 56 days, rebuild with `make all` | Long retention, time travel, partition expiration per table |
| 10 GB storage, 1 TB queries/month | Partitioned + clustered tables, dry runs, `maximum_bytes_billed` in the profile, dbt once per backfill | Reservations / slot commitments, cost dashboards |
| Local Spark | `local[*]` on a laptop | Dataproc Serverless or Dataflow reading from GCS |
| Local Airflow | Astro CLI in Docker | Cloud Composer |
| Auth | User ADC | Service accounts with least privilege, Workload Identity Federation for CI |

## 9. Scaling plan (100x)

- **Ingestion**: landing files to GCS; Spark on Dataproc Serverless with splittable formats
  (Parquet/Avro from the API instead of gzip CSV), or a Dataflow job; partition the dedupe by date
  so the shuffle stays per-day.
- **Warehouse**: `fct_*` become `insert_overwrite` incrementals on the date partition with the same
  3-day lookback as Spark; `dim_user` becomes a MERGE snapshot on users seen since the last run;
  `stg_ga4__events` reads the export's daily tables incrementally.
- **Cost**: BigQuery reservations with autoscaling; require partition filters on facts
  (`require_partition_filter`); materialize `int_sessions` as a table if several marts read it.
- **Orchestration**: Cloud Composer, dataset-aware scheduling between ingestion and dbt, SLAs and
  alerting on the freshness tests.
- **Quality**: data contracts on the landing schema, anomaly detection per campaign instead of per
  table, triage reports routed to the owning team's queue.

## 10. Open questions

- The seed is curated by hand from what GA4 exposes; a real CDP would map campaigns via UTM ids
  shared with the ads platform. How should unmapped campaigns be owned operationally?
- Attribution lookback is 30 days but the warehouse keeps 56, so early-window orders see truncated
  history. Acceptable for a demo; production needs the full lookback before the reporting window.
- Should the 3σ volume test be per campaign? Per-table thresholds miss one campaign going dark.

## Gotchas found while building

- `partitionBy("date")` strips `date` from the Parquet files, so the job writes `cost_date` as a
  regular column for the BigQuery partition field.
- Spark writes timestamps as INT96 by default; BigQuery wants `TIMESTAMP_MICROS`
  (`spark.sql.parquet.outputTimestampType`).
- `cost_micros / 1_000_000` in Spark is a double; casting the long to `decimal(24,0)` before
  dividing keeps v1 and v2 costs identical to the micro.
- Spark CSV with an explicit schema ignores header names by default (positional). `enforceSchema=false`
  makes a renamed column an error instead of silently mapping the wrong data.
- A rerun of an old day that reads only files up to that day un-applies restatements that arrived
  later. The job reads landing files up to ds+3 for that reason.
- `array_agg(... limit 1)[offset(0)]` fails on all-null groups in BigQuery; use `ignore nulls` with
  `safe_offset`.
- In this GA4 export `session_start` events carry no `campaign`/`medium`/`source` params at all
  (profiling returned one all-null row); they ride on `page_view`, `user_engagement`, `scroll`, ...
  Sessions therefore take the first non-null value from any of their events. The profiling query
  also surfaced six email campaigns (`NewYear_V1`, `Holiday_V2`, ...) that the first seed missed.
- Many GA4 sample purchases have `transaction_id = '(not set)'`; deduping on it would collapse them
  into one order, so `int_purchases` builds a surrogate key for those.
