"""Load the Spark output into BigQuery, one partition at a time, idempotently.

The sandbox has no DML, so we use load jobs with WRITE_TRUNCATE on a partition
decorator (`table$YYYYMMDD`): the job replaces exactly that partition and nothing else.
Loading the same day twice gives the same table.

For each date it loads three things:
  raw.ads_cost$D               the clean Parquet file for cost date D
  raw.ads_cost_load_metrics$D  one row with the Spark "written" count for D (reconciliation)
  raw.ads_cost_quarantine$D    the rejected rows from landing file D (data health page)

    python -m loaders.load_partition --ds 2026-10-12               # window ds-3 .. ds
    python -m loaders.load_partition --start 2026-08-18 --end 2026-10-12
"""
from __future__ import annotations

import argparse
import datetime as dt
import io
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from common import rebase
from common.bq import client
from common.config import METRICS_DIR, QUARANTINE_DIR, RAW_DATASET, WAREHOUSE_DIR, project_id


def _single_file(directory: Path) -> Path:
    files = sorted(directory.glob("*.parquet"))
    if len(files) != 1:
        raise RuntimeError(f"expected exactly one parquet file in {directory}, got {len(files)}")
    return files[0]


def _partition(table: str, d: dt.date) -> str:
    return f"{project_id()}.{RAW_DATASET}.{table}${d:%Y%m%d}"


def _truncate_partition_config(source_format):
    from google.cloud import bigquery
    return bigquery.LoadJobConfig(source_format=source_format,
                                  write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE)


def load_parquet(bq, path: Path, table: str, d: dt.date) -> int:
    from google.cloud import bigquery
    with open(path, "rb") as f:
        job = bq.load_table_from_file(f, _partition(table, d),
                                      job_config=_truncate_partition_config(bigquery.SourceFormat.PARQUET))
    job.result()
    return job.output_rows


def load_metrics_row(bq, d: dt.date, metrics: dict) -> None:
    from google.cloud import bigquery
    row = {
        "cost_date": str(d),
        "written_rows": metrics["written_by_date"].get(str(d), 0),
        "spend_usd": str(metrics["spend_usd_by_date"].get(str(d), 0)),
        "spark_run_ds": metrics["ds"],
        "loaded_at": dt.datetime.now(dt.timezone.utc).isoformat(),
    }
    data = io.BytesIO((json.dumps(row) + "\n").encode())
    bq.load_table_from_file(
        data, _partition("ads_cost_load_metrics", d),
        job_config=_truncate_partition_config(bigquery.SourceFormat.NEWLINE_DELIMITED_JSON)).result()


def read_metrics(run_ds: dt.date) -> dict:
    path = METRICS_DIR / f"ds={run_ds}" / "counts.json"
    if not path.exists():
        raise FileNotFoundError(f"{path} missing: run the Spark job for {run_ds} first")
    return json.loads(path.read_text())


def load_date(bq, d: dt.date, run_ds: dt.date) -> None:
    """Load cost date d using the outputs of the Spark run for run_ds (the latest run that wrote d)."""
    metrics = read_metrics(run_ds)
    expected = metrics["written_by_date"].get(str(d))
    if expected is None:
        raise RuntimeError(f"Spark run {run_ds} did not write {d}; window was "
                           f"{metrics['window_start']}..{metrics['window_end']}")
    n = load_parquet(bq, _single_file(WAREHOUSE_DIR / f"date={d}"), "ads_cost", d)
    if n != expected:
        raise RuntimeError(f"loaded {n} rows for {d} but Spark wrote {expected}")
    load_metrics_row(bq, d, metrics)
    q_dir = QUARANTINE_DIR / f"landing_dt={d}"
    q = load_parquet(bq, _single_file(q_dir), "ads_cost_quarantine", d) if q_dir.exists() else 0
    print(f"{d}: ads_cost={n} rows, quarantine={q} rows (spark run {run_ds})")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--ds", type=dt.date.fromisoformat)
    p.add_argument("--start", type=dt.date.fromisoformat)
    p.add_argument("--end", type=dt.date.fromisoformat)
    p.add_argument("--window", type=int, default=3)
    p.add_argument("--parallel", type=int, default=8, help="dates loaded concurrently")
    args = p.parse_args()

    rb = rebase.load()
    window_start = dt.date.fromisoformat(rb["window_start"])
    if args.ds:
        dates = [args.ds - dt.timedelta(days=i) for i in range(args.window, -1, -1)]
        jobs = [(d, args.ds) for d in dates if d >= window_start]
    elif args.start and args.end:
        # every date once, using the last Spark run whose window covered it
        n = (args.end - args.start).days + 1
        dates = [args.start + dt.timedelta(days=i) for i in range(n)]
        jobs = [(d, min(d + dt.timedelta(days=args.window), args.end)) for d in dates]
    else:
        p.error("pass --ds, or --start and --end")
    bq = client()
    # each date writes its own partitions, so the load jobs are independent
    with ThreadPoolExecutor(max_workers=args.parallel) as pool:
        list(pool.map(lambda job: load_date(bq, *job), jobs))


if __name__ == "__main__":
    main()
