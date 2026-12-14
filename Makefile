# AdLedger. Run `make help` for the list. BigQuery targets need ADLEDGER_PROJECT and
# `gcloud auth application-default login`.
SHELL := /bin/bash
# show progress live, even when output is piped to a log
export PYTHONUNBUFFERED := 1
PY    ?= .venv/bin/python
DBT   ?= $(abspath .venv/bin/dbt)
DS    ?= $(shell $(PY) -c "import json;print(json.load(open('config/rebase.json'))['window_end'])" 2>/dev/null)
START  = $(shell $(PY) -c "import json;print(json.load(open('config/rebase.json'))['window_start'])")
END    = $(shell $(PY) -c "import json;print(json.load(open('config/rebase.json'))['window_end'])")
TRIAGE_BACKEND ?= gemini

.PHONY: help setup rebase bq-setup profile ga4 cache-sessions generate spark load dbt backfill all day \
        test lint docs idempotency bytes spark-bench numbers charts triage triage-eval \
        airflow-creds airflow-start airflow-backfill clean

help:  ## show targets
	@grep -E '^[a-z0-9-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-16s %s\n", $$1, $$2}'

setup:  ## create .venv, install requirements and dbt packages
	python3.11 -m venv .venv || python3 -m venv .venv
	$(PY) -m pip install -q --upgrade pip && $(PY) -m pip install -q -r requirements.txt
	cd dbt && $(DBT) deps --profiles-dir .

rebase:  ## compute the date offset so GA4 data ends yesterday (config/rebase.json)
	$(PY) -m common.rebase

bq-setup:  ## create datasets raw, analytics, dq and the raw tables
	$(PY) -m loaders.setup_bigquery

profile:  ## Phase 1: run docs/exploration.sql on the public GA4 sample
	$(PY) -m loaders.profile_ga4

ga4:  ## copy GA4 into raw.ga4_events with rebased dates (CTAS)
	$(PY) -m loaders.copy_ga4

cache-sessions:  ## cache GA4 sessions per campaign-day for the generator
	$(PY) -m loaders.cache_campaign_sessions

generate:  ## write synthetic ads cost CSVs for the whole window + fx_rates seed
	$(PY) -m generator.generate_ads_cost --all

spark:  ## run the Spark job for every day in the window (one session)
	$(PY) -m spark_jobs.clean_ads_cost --start $(START) --end $(END)

load:  ## load every partition into raw.ads_cost (WRITE_TRUNCATE per partition)
	$(PY) -m loaders.load_partition --start $(START) --end $(END)

dbt:  ## dbt build (seeds, models, tests), then publish test results to dq.test_results
	cd dbt && $(DBT) deps --profiles-dir . >/dev/null && \
	($(DBT) source freshness --profiles-dir . || echo "source freshness check failed (see above)") && \
	$(DBT) build --profiles-dir .; status=$$?; \
	cd .. && $(PY) -m loaders.publish_dq_results; exit $$status

backfill: generate spark load dbt  ## everything after the GA4 copy, for the whole window

all: rebase bq-setup ga4 cache-sessions backfill  ## build the warehouse from scratch

day:  ## one daily run without Airflow: make day DS=2026-12-13
	$(PY) -m generator.generate_ads_cost --ds $(DS)
	$(PY) -m spark_jobs.clean_ads_cost --ds $(DS)
	$(PY) -m loaders.load_partition --ds $(DS)

test:  ## unit tests
	$(PY) -m pytest -q tests/

lint:  ## sqlfluff on dbt models and tests
	.venv/bin/sqlfluff lint dbt/models dbt/tests

docs:  ## dbt docs (lineage graph) on http://localhost:8080
	cd dbt && $(DBT) docs generate --profiles-dir . && $(DBT) docs serve --profiles-dir . --port 8080

idempotency:  ## rerun 3 random days and compare BigQuery before/after
	$(PY) -m scripts.check_idempotency --days 3

bytes:  ## bytes scanned with and without partitioning/clustering
	$(PY) -m scripts.measure_bytes

spark-bench:  ## shuffle.partitions tuning for one run date
	$(PY) -m scripts.benchmark_spark --ds $(DS)

numbers:  ## collect results into docs/results.md
	cd dbt && $(DBT) parse --profiles-dir ci_profiles >/dev/null
	$(PY) -m scripts.collect_numbers

charts:  ## redraw the README charts in docs/img/ from the measured results
	$(PY) -m scripts.make_charts

triage:  ## triage the last dbt run (TRIAGE_BACKEND=gemini|ollama|heuristic)
	$(PY) -m triage.triage_agent --backend $(TRIAGE_BACKEND)

triage-eval:  ## inject the scripted faults and score the triage agent
	$(PY) -m triage.fault_injection.run_eval --backend $(TRIAGE_BACKEND)

airflow-creds:  ## copy your gcloud ADC into airflow/include/gcloud (gitignored) for the containers
	mkdir -p airflow/include/gcloud
	cp ~/.config/gcloud/application_default_credentials.json airflow/include/gcloud/
	chmod 644 airflow/include/gcloud/application_default_credentials.json
	@test -f airflow/.env || (cp airflow/.env.example airflow/.env && echo "created airflow/.env: set ADLEDGER_PROJECT")

airflow-start:  ## start Airflow locally (Astro CLI + Docker)
	mkdir -p data dbt/target dbt/logs triage/reports && chmod -R a+rwX data dbt/target dbt/logs dbt/seeds triage/reports config
	cd airflow && astro dev start

airflow-backfill:  ## backfill the whole window through Airflow
	cd airflow && astro dev run dags backfill -s $(START) -e $(END) adledger_daily

clean:  ## remove local data and build output (not BigQuery)
	rm -rf data dbt/target dbt/logs spark-warehouse
