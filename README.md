# AdLedger

**One tested source of truth for ad spend and customer revenue, built on BigQuery.**

AdLedger joins real GA4 e-commerce behaviour (the public Google Merchandise Store sample) with
synthetic Google Ads cost data. It answers one question that marketing teams ask every day:
*which campaigns pay for themselves (ROAS)?* The answer comes from a pipeline that is
idempotent, reconciled back to raw data, and covered by tests.

![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apachespark&logoColor=white)
![BigQuery](https://img.shields.io/badge/BigQuery-sandbox-669DF6?logo=googlebigquery&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-1.10-FF694B?logo=dbt&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-2.10-017CEE?logo=apacheairflow&logoColor=white)
![Cost](https://img.shields.io/badge/cost-%E2%82%B90-success)

| | |
|---|---|
| **ETL** | PySpark cleans messy ad-cost files (duplicates, late restatements, schema drift, bad rows, two currencies) before they reach the warehouse |
| **ELT** | dbt models both sources inside BigQuery into a star schema with an SCD Type 2 customer dimension, plus last-touch and linear attribution |
| **Quality** | 71 dbt tests, including reconciliation back to raw. Every injected fault (10 of 10) was caught |
| **Orchestration** | An Airflow DAG with daily runs, backfills, retries, and safe reruns. A full 56-day backfill ran 56 of 56 runs green |
| **AI triage** | When tests fail, an LLM (Gemini or Ollama) drafts a root-cause note. It is scored on the injected faults |

> **Note:** The ads cost data is **synthetic**, because real Google Ads data is not public. The
> generator reproduces the API's known quirks and scales clicks by real GA4 sessions per
> campaign, so spend and revenue still join on real behaviour.

---

## How it works

```mermaid
flowchart TD
    subgraph SRC["1 · Sources"]
        GA4[("GA4 public sample<br/>real e-commerce events")]
        GEN["Ads cost generator<br/>duplicates · restatements · schema drift<br/>bad rows · USD + INR"]
    end

    subgraph ETL["2 · ETL with PySpark (local)"]
        LAND[/"landing CSVs<br/>v1 cost / v2 cost_micros"/]
        SPARK["clean_ads_cost<br/>validate schema → quarantine bad rows<br/>→ dedupe, latest restatement wins → FX to USD"]
        PQ[/"clean Parquet<br/>+ row-count metrics"/]
        QUAR[/"quarantine<br/>rows + reason"/]
    end

    subgraph BQ["3 · ELT with dbt on BigQuery"]
        RAWG[("raw.ga4_events")]
        RAWA[("raw.ads_cost<br/>partition overwrite")]
        STG["staging<br/>flatten, type, convert"]
        INT["intermediate<br/>sessions · purchases<br/>last-touch + linear attribution"]
        MART[("marts<br/>fct_campaign_daily (ROAS) · fct_orders · fct_sessions<br/>dim_user (SCD2) · dim_campaign · dim_date")]
        RPT["reporting views<br/>for BI dashboards"]
    end

    TESTS{"71 dbt tests<br/>reconciliation · SCD2<br/>anomaly · FX"}
    DQ[("dq.test_results")]
    TRI["LLM triage<br/>root-cause note"]

    GA4 -- "CTAS, dates rebased" --> RAWG
    GEN --> LAND --> SPARK
    SPARK --> PQ
    SPARK --> QUAR
    PQ -- "load job, WRITE_TRUNCATE" --> RAWA
    RAWG --> STG
    RAWA --> STG
    STG --> INT --> MART --> RPT
    MART --> TESTS
    TESTS -- "results" --> DQ
    TESTS -. "on failure" .-> TRI
```

### Daily run (Airflow DAG `adledger_daily`)

```mermaid
flowchart LR
    A[generate_ads_cost] --> B["spark_clean<br/>window ds-3..ds"] --> C["load_partitions<br/>4 partitions"] --> D{latest_only}
    D --> E[dbt_build]
    E --> F[publish_dq_results]
    E -. failed .-> G[llm_triage]
    E -. failed .-> H[fail_run_if_dbt_failed]
```

Each run reprocesses the last 4 days (`ds-3..ds`) because ads restatements arrive late, and it
**overwrites** those partitions whole. So a rerun or a full backfill always produces the same
tables. During a backfill, dbt runs only on the latest interval, which protects the sandbox's
1 TB/month query quota.

<details>
<summary>Static architecture diagram</summary>

![architecture](docs/img/architecture.png)
</details>

---

## Screenshots

**Airflow:** a full 56-day backfill of `adledger_daily`, with all 56 runs green. Generate, Spark, and load
run every day. dbt runs only on the latest day (`latest_only`), and the triage and fail tasks are
skipped because nothing broke.

![Airflow grid view of the 56-day backfill](docs/img/airflow_grid.png)

**Airflow:** the final run's task graph. The dbt build and dq publishing succeeded, and the failure branch was skipped.

![Airflow graph view of the final run](docs/img/airflow_graph.png)

**dbt lineage:** from sources (green) through staging, intermediate, and marts to reporting views and tests.

![dbt lineage graph](docs/img/lineage.png)

**dbt docs:** every model is documented and partitioned. Shown here is the ROAS mart, `fct_campaign_daily`.

![dbt docs for fct_campaign_daily](docs/img/dbt_docs.png)

---

## Results

All numbers come from one run on 2026-12-14, over the 56-day window 2026-10-19 to 2026-12-13.
It ran on a laptop (16 cores, `local[*]`), the BigQuery sandbox, and Airflow in Docker. To
regenerate them, run `make numbers` and then `make charts`. The details are in
[`docs/results/`](docs/results/).

![results](docs/img/results.png)

| Metric | Value |
|---|---|
| Ad-cost rows generated (56 days) → clean rows loaded | 12,726,478 → **9,642,055** (counts reconciled by a test) |
| Bad rows quarantined, with a reason | 63,635 |
| Airflow backfill (56 daily runs, one at a time) | **56 of 56 succeeded**, 55 s mean per run, about 53 min in total |
| Spark task per daily run (4-day window, including JVM start) | 17.9 s median |
| Spark shuffle-partition tuning (one run, warm session) | 16 partitions: 5.4 s vs 6.6 s at the default 200 ([details](docs/results/spark_tuning.md)) |
| Rerun of old days in BigQuery (3 days, 12 partitions rewritten) | **0 rows changed**, identical content hashes ([details](docs/results/idempotency.md)) |
| Bytes scanned, partitioned + clustered vs flat | 56.7 MB vs 453.6 MB, **88% less** ([details](docs/results/bytes_scanned.md)) |
| dbt models / tests / seeds | 17 / 71 / 2, all 71 tests pass on BigQuery in about 1 minute |
| GA4 events / users / sessions / orders | 2,450,798 / 177,275 / 225,233 / 3,098 |
| Paid ROAS, last-touch (linear) | `<Other>` 1.85 (1.92) · `(data deleted)` 11.30 (8.45) · Data Share Promo 0.80 (0.34) |

### Fault injection

Ten realistic breakages are injected, one at a time: a skipped dedupe, a double load, a dropped
partition, a wrong FX rate, a renamed column, and others. The pipeline catches every one of them.
The triage agent then has to name the broken layer and the root cause.

![triage evaluation](docs/img/triage_eval.png)

The rule-based baseline gets **7 of 10** fully right ([table](docs/results/triage_eval_heuristic.md)).
Run `make triage-eval` to score the Gemini backend.

---

## Project structure

```
AdLedger/
├── generator/          Synthetic Google Ads cost data (deterministic per day; config.yaml sets every messiness rate)
├── spark_jobs/         PySpark ETL: explicit schemas, quarantine, dedupe, FX to USD, dynamic partition overwrite
├── loaders/            BigQuery setup + DDL, GA4 copy, partition loads, dq results publisher, GA4 profiling
├── dbt/                ELT inside BigQuery
│   ├── models/
│   │   ├── staging/        stg_ga4__events, stg_ads__cost
│   │   ├── intermediate/   sessions, purchases, touchpoints, last-touch + linear attribution
│   │   ├── marts/          fct_campaign_daily, fct_orders, fct_sessions, dim_user (SCD2), dim_campaign, dim_date
│   │   └── reporting/      rpt_* views for dashboards
│   ├── seeds/          campaign_map, fx_rates
│   └── tests/          8 singular tests: reconciliation, SCD2, anomaly, FX, quarantine rate
├── airflow/            Astro project: dags/adledger_daily.py
├── triage/             LLM triage agent (Gemini / Ollama / rule-based) + fault_injection/ evaluation
├── common/             Shared config, BigQuery helpers, date rebasing, step runner
├── scripts/            Benchmarks and proofs: idempotency, bytes scanned, Spark tuning, results collector
├── tests/              pytest for the generator, Spark job, triage agent, dq publisher
├── docs/
│   ├── design_doc.md       Design decisions, alternatives, data quality strategy, scaling plan
│   ├── data_dictionary.md  Every table and column (generated from the dbt YAML)
│   ├── exploration.sql     The analyst prototype queries on the GA4 sample
│   ├── results/            Measured outputs written by the scripts
│   └── img/                Diagrams and screenshots
├── .github/            CI workflow and PR template
├── Makefile            Every command (run `make help`)
└── requirements.txt
```

---

## Quick start

**Prerequisites:**

- Python 3.11
- Java 17 (for PySpark)
- The gcloud CLI
- A Google Cloud project with the [BigQuery sandbox](https://cloud.google.com/bigquery/docs/sandbox). No billing is needed.

```bash
gcloud auth application-default login
export ADLEDGER_PROJECT=your-project-id

make setup     # create .venv, install requirements and dbt packages
make all       # rebase dates, create datasets, copy GA4, generate, Spark, load, dbt build
make numbers   # write the results table to docs/results/summary.md
make charts    # redraw the README charts in docs/img/
```

**Without GCP:** these targets need no cloud account. They generate the synthetic data, run the
Spark ETL, and run the unit tests and SQL lint.

```bash
make rebase generate spark test lint
```

<details>
<summary>More commands: a single day, Airflow, triage, docs</summary>

```bash
# one daily run by hand
make day DS=2026-12-13        # generate → spark (window ds-3..ds) → load 4 partitions
make dbt                      # dbt build + publish test results to dq.test_results

# Airflow (Astro CLI + Docker)
make airflow-creds            # copy your ADC into a gitignored folder, create airflow/.env
make airflow-start            # UI URL is printed on start (admin/admin)
make airflow-backfill         # backfill the whole window

# triage
export GEMINI_API_KEY=...     # free key: https://aistudio.google.com/apikey
make triage                   # diagnose the last dbt run → triage/reports/
make triage-eval              # inject 10 faults and score the agent
make triage-eval TRIAGE_BACKEND=heuristic   # rule-based baseline, no LLM

# proofs and docs
make idempotency              # rerun 3 random days, compare BigQuery before and after
make bytes                    # bytes scanned with and without partitioning
make docs                     # dbt docs + lineage graph on http://localhost:8080
```
</details>

---

## Design highlights

**Late data and idempotency.** Restatements can change the last three days. So every run for a
date `ds` reprocesses the window `ds-3..ds` and overwrites those partitions completely:

- Spark uses dynamic partition overwrite.
- BigQuery uses load jobs that `WRITE_TRUNCATE` a partition decorator (`raw.ads_cost$20261012`).
- The generator is deterministic for each day.

**Schema drift.** Spark checks each CSV header against an explicit `StructType`. A renamed column
fails the job instead of silently shifting data. Both v1 `cost` and v2 `cost_micros` become an
exact `decimal(18,6)`, and a unit test proves they give identical USD amounts.

**SCD Type 2 without MERGE.** The sandbox has no DML, so `dim_user` is rebuilt from daily
snapshots. `lag()` flags each change, and a running sum numbers the versions. Each fact looks up
the user version that was valid on the event date.

**Single source of truth.** Spend, revenue, and ROAS each have exactly one definition. Tests
reconcile them back to raw:

- Mart spend equals raw cost for every day.
- Attributed revenue equals order revenue under both attribution models.
- Raw row counts equal Spark's written counts.

**Sandbox constraints.** The sandbox allows no DML, expires tables after 60 days, and caps
storage at 10 GB. The project works within these limits:

- dbt uses only table and view materializations.
- Dates are rebased so the data ends yesterday, and `make all` rebuilds everything in one command.
- Partitioning, clustering, and `maximum_bytes_billed` keep queries cheap.

The [design doc](docs/design_doc.md) covers what would change in production and at 100x scale.

## CI

GitHub Actions runs on every pull request:

- pytest, with Java 17 for Spark
- sqlfluff
- `dbt parse`
- an Airflow DAG import check

Optional slim CI: if you set the repo variable `ADLEDGER_PROJECT` and the secret `GCP_SA_KEY`, it
also builds the modified models (`state:modified+`) into a separate `ci` dataset.

## License

[MIT](LICENSE)
