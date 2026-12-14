"""Measure what partitioning and clustering save for a typical dashboard query:
last 7 days of spend for one campaign and device, against raw.ads_cost (partitioned by
cost_date, clustered by campaign_id, device) versus an unpartitioned copy.
Runs the real queries (dry runs ignore clustering) and reads bytes processed.

    python -m scripts.measure_bytes
"""
from __future__ import annotations

from google.cloud import bigquery

from common.bq import client, human_bytes
from common.config import REPO_ROOT, RAW_DATASET, project_id

OUT = REPO_ROOT / "docs" / "results" / "bytes_scanned.md"
QUERY = """
select cost_date, sum(clicks) as clicks, sum(cost_usd) as spend_usd
from `{table}`
where cost_date >= date_sub(current_date(), interval 7 day)
  and campaign_id = 'cmp_101' and device = 'mobile'
group by cost_date
"""


def bytes_processed(bq, sql: str) -> int:
    job = bq.query(sql, job_config=bigquery.QueryJobConfig(use_query_cache=False))
    job.result()
    return job.total_bytes_processed


def main() -> None:
    bq = client()
    base = f"{project_id()}.{RAW_DATASET}.ads_cost"
    flat = f"{base}_unpartitioned"
    bq.query(f"create or replace table `{flat}` as select * from `{base}`").result()
    try:
        flat_b = bytes_processed(bq, QUERY.format(table=flat))
        part_b = bytes_processed(bq, QUERY.format(table=base))
    finally:
        bq.delete_table(flat, not_found_ok=True)
    saving = 1 - part_b / flat_b if flat_b else 0
    text = (f"# Bytes scanned: partitioning and clustering\n\n"
            f"Query: last 7 days of spend for one campaign on mobile.\n\n```sql{QUERY}```\n\n"
            f"| table layout | bytes processed |\n|---|---|\n"
            f"| unpartitioned copy | {human_bytes(flat_b)} |\n"
            f"| partitioned by cost_date, clustered by campaign_id, device | {human_bytes(part_b)} |\n\n"
            f"**{saving:.0%} fewer bytes scanned.**\n")
    OUT.write_text(text)
    print(text)


if __name__ == "__main__":
    main()
