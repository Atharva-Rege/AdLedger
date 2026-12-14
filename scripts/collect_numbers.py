"""Collect the numbers for the README results table into
docs/results/summary.md. Local numbers always; BigQuery numbers when ADLEDGER_PROJECT is set.

    python -m scripts.collect_numbers
"""
from __future__ import annotations

import gzip
import json
import os
from pathlib import Path

import pyarrow.parquet as pq

from common.config import DBT_DIR, LANDING_DIR, METRICS_DIR, QUARANTINE_DIR, REPO_ROOT, WAREHOUSE_DIR

OUT = REPO_ROOT / "docs" / "results" / "summary.md"


def landing_rows() -> int:
    total = 0
    for path in LANDING_DIR.glob("v*/dt=*/*.csv.gz"):
        with gzip.open(path, "rb") as f:
            total += sum(1 for _ in f) - 1
    return total


def parquet_rows(root: Path) -> int:
    return sum(pq.ParquetFile(p).metadata.num_rows for p in root.rglob("*.parquet"))


def quarantine_by_reason() -> dict[str, int]:
    out: dict[str, int] = {}
    for p in QUARANTINE_DIR.rglob("*.parquet"):
        for reason in pq.read_table(p, columns=["dq_reason"]).column("dq_reason").to_pylist():
            out[reason] = out.get(reason, 0) + 1
    return dict(sorted(out.items()))


def dbt_counts() -> dict[str, int]:
    manifest = DBT_DIR / "target" / "manifest.json"
    if not manifest.exists():
        return {}
    nodes = json.loads(manifest.read_text())["nodes"].values()
    kinds: dict[str, int] = {}
    for n in nodes:
        if n["package_name"] == "adledger":
            kinds[n["resource_type"]] = kinds.get(n["resource_type"], 0) + 1
    return kinds


def ga4_numbers() -> dict | None:
    if not os.environ.get("ADLEDGER_PROJECT"):
        return None
    from common.bq import client
    from common.config import ANALYTICS_DATASET, RAW_DATASET, project_id
    p = project_id()
    sql = f"""
    select
      (select count(*) from `{p}.{RAW_DATASET}.ga4_events`) as events,
      (select count(distinct user_pseudo_id) from `{p}.{RAW_DATASET}.ga4_events`) as users,
      (select count(*) from `{p}.{ANALYTICS_DATASET}.fct_sessions`) as sessions,
      (select count(*) from `{p}.{ANALYTICS_DATASET}.fct_orders`) as orders,
      (select count(*) from `{p}.{RAW_DATASET}.ads_cost`) as ads_rows_loaded
    """
    return dict(next(iter(client().query(sql).result())))


def main() -> None:
    generated = landing_rows()
    written = parquet_rows(WAREHOUSE_DIR)
    quarantine = quarantine_by_reason()
    q_total = sum(quarantine.values())
    runtimes = [json.loads(p.read_text())["runtime_seconds"] for p in METRICS_DIR.glob("ds=*/counts.json")]
    kinds = dbt_counts()
    lines = ["# Results", "", "Measured numbers. Regenerate with `make numbers`.", "",
             "| metric | value |", "|---|---|",
             f"| ad-cost rows generated (landing CSVs, incl. duplicates and restatements) | {generated:,} |",
             f"| rows quarantined | {q_total:,} ({', '.join(f'{k}: {v:,}' for k, v in quarantine.items())}) |",
             f"| rows removed by dedupe / restatement resolution | {generated - q_total - written:,} |",
             f"| clean rows written by Spark (= loaded to BigQuery) | {written:,} |",
             f"| Spark runs | {len(runtimes)} |"]
    if runtimes:
        lines.append(f"| Spark runtime per 4-day window (median) | {sorted(runtimes)[len(runtimes) // 2]:.1f} s |")
    if kinds:
        lines += [f"| dbt models | {kinds.get('model', 0)} |", f"| dbt tests | {kinds.get('test', 0)} |",
                  f"| dbt seeds | {kinds.get('seed', 0)} |"]
    ga4 = ga4_numbers()
    if ga4:
        lines += [f"| GA4 events (rebased window) | {ga4['events']:,} |", f"| GA4 users | {ga4['users']:,} |",
                  f"| sessions | {ga4['sessions']:,} |", f"| orders | {ga4['orders']:,} |",
                  f"| ad-cost rows in BigQuery | {ga4['ads_rows_loaded']:,} |"]
    for name in ["spark_tuning.md", "bytes_scanned.md", "idempotency.md"]:
        if (OUT.parent / name).exists():
            lines.append(f"| see also | [{name}]({name}) |")
    for ev in sorted(OUT.parent.glob("triage_eval_*.md")):
        lines.append(f"| triage evaluation | [{ev.name}]({ev.name}) |")
    OUT.write_text("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
