"""Parse dbt's target/run_results.json and append one row per test to dq.test_results
(load job, WRITE_APPEND: allowed on the sandbox). The data health dashboard reads it.

    python -m loaders.publish_dq_results                  # after `dbt build`
    python -m loaders.publish_dq_results --dry-run        # print rows, no BigQuery
"""
from __future__ import annotations

import argparse
import datetime as dt
import io
import json
from pathlib import Path

from common.config import DBT_DIR, DQ_DATASET

TARGET_DIR = DBT_DIR / "target"


def test_rows(run_results: dict, manifest: dict | None = None) -> list[dict]:
    nodes = (manifest or {}).get("nodes", {})
    meta = run_results["metadata"]
    started = meta.get("invocation_started_at") or meta["generated_at"]
    published = dt.datetime.now(dt.timezone.utc).isoformat()
    rows = []
    for r in run_results["results"]:
        uid = r["unique_id"]
        if not uid.startswith("test."):
            continue
        node = nodes.get(uid, {})
        attached = node.get("attached_node") or next(iter(node.get("depends_on", {}).get("nodes", [])), None)
        rows.append({
            "run_id": meta["invocation_id"],
            "invocation_started_at": started,
            "unique_id": uid,
            "test_name": node.get("name") or uid.split(".")[2],
            "attached_node": attached,
            "severity": (node.get("config") or {}).get("severity"),
            "status": r["status"],
            "failures": r.get("failures"),
            "message": r.get("message"),
            "execution_time_seconds": r.get("execution_time"),
            "published_at": published,
        })
    return rows


def load_rows(rows: list[dict]) -> None:
    from google.cloud import bigquery

    from common.bq import client
    from common.config import project_id
    data = io.BytesIO("".join(json.dumps(r) + "\n" for r in rows).encode())
    cfg = bigquery.LoadJobConfig(source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
                                 write_disposition=bigquery.WriteDisposition.WRITE_APPEND)
    client().load_table_from_file(data, f"{project_id()}.{DQ_DATASET}.test_results", job_config=cfg).result()


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--target-dir", type=Path, default=TARGET_DIR)
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()
    run_results = json.loads((args.target_dir / "run_results.json").read_text())
    manifest_path = args.target_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else None
    rows = test_rows(run_results, manifest)
    by_status: dict[str, int] = {}
    for r in rows:
        by_status[r["status"]] = by_status.get(r["status"], 0) + 1
    print(f"{len(rows)} test results: {by_status}")
    if args.dry_run:
        for r in rows:
            print(json.dumps(r))
    elif rows:
        load_rows(rows)
        print(f"appended to {DQ_DATASET}.test_results")


if __name__ == "__main__":
    main()
