"""Shared paths and settings. Everything is overridable with environment variables
so the same code runs on a laptop, inside the Airflow container, and in CI."""
from __future__ import annotations

import os
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = Path(os.environ.get("ADLEDGER_DATA_DIR", REPO_ROOT / "data"))

LANDING_DIR = DATA_DIR / "landing" / "ads_cost"          # v1/dt=..., v2/dt=...
WAREHOUSE_DIR = DATA_DIR / "warehouse" / "ads_cost_clean"  # date=.../part-*.parquet
QUARANTINE_DIR = DATA_DIR / "quarantine" / "ads_cost"      # landing_dt=.../part-*.parquet
METRICS_DIR = DATA_DIR / "metrics"                         # ds=.../counts.json
CACHE_DIR = DATA_DIR / "cache"

DBT_DIR = REPO_ROOT / "dbt"
SEEDS_DIR = DBT_DIR / "seeds"
CAMPAIGN_MAP_PATH = SEEDS_DIR / "campaign_map.csv"
FX_RATES_PATH = SEEDS_DIR / "fx_rates.csv"
REBASE_PATH = REPO_ROOT / "config" / "rebase.json"
CAMPAIGN_SESSIONS_CACHE = CACHE_DIR / "campaign_sessions.csv"

RAW_DATASET = os.environ.get("ADLEDGER_RAW_DATASET", "raw")
ANALYTICS_DATASET = os.environ.get("ADLEDGER_ANALYTICS_DATASET", "analytics")
DQ_DATASET = os.environ.get("ADLEDGER_DQ_DATASET", "dq")
BQ_LOCATION = os.environ.get("ADLEDGER_BQ_LOCATION", "US")


def project_id() -> str:
    project = os.environ.get("ADLEDGER_PROJECT") or os.environ.get("GOOGLE_CLOUD_PROJECT")
    if not project:
        raise SystemExit("Set ADLEDGER_PROJECT to your GCP project id (see README, Quick start).")
    return project
