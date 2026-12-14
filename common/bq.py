"""Thin BigQuery helpers. Imports google-cloud-bigquery lazily so local-only steps
(generator, Spark, unit tests) do not need GCP credentials."""
from __future__ import annotations

from common.config import BQ_LOCATION, project_id


def client():
    from google.cloud import bigquery
    return bigquery.Client(project=project_id(), location=BQ_LOCATION)


def dry_run_bytes(bq, sql: str) -> int:
    from google.cloud import bigquery
    job = bq.query(sql, job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False))
    return job.total_bytes_processed


def human_bytes(n: int | None) -> str:
    n = float(n or 0)
    for unit in ["B", "KB", "MB", "GB", "TB"]:
        if n < 1024 or unit == "TB":
            return f"{n:,.1f} {unit}"
        n /= 1024
    return f"{n:,.1f} TB"
