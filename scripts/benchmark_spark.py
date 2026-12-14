"""Time the Spark job for one run date at several spark.sql.shuffle.partitions values.
The dedupe window function is the shuffle stage that this setting controls; on a
laptop-sized window the default of 200 mostly adds task overhead.
Writes docs/results/spark_tuning.md. Output tables are rewritten identically each run.

    python -m scripts.benchmark_spark --ds 2026-10-12 --partitions 4,16,64,200
"""
from __future__ import annotations

import argparse
import datetime as dt
import statistics

from common import rebase
from common.config import REPO_ROOT
from spark_jobs.clean_ads_cost import build_spark, run_window

OUT = REPO_ROOT / "docs" / "results" / "spark_tuning.md"


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--ds", type=dt.date.fromisoformat)
    p.add_argument("--partitions", default="4,16,64,200")
    p.add_argument("--repeats", type=int, default=3)
    args = p.parse_args()
    ds = args.ds or dt.date.fromisoformat(rebase.load()["window_end"])
    spark = build_spark()
    spark.sparkContext.setLogLevel("ERROR")
    run_window(spark, ds)  # warm-up: JVM, file cache
    rows, read_rows = [], None
    for n in [int(x) for x in args.partitions.split(",")]:
        spark.conf.set("spark.sql.shuffle.partitions", str(n))
        times = []
        for _ in range(args.repeats):
            m = run_window(spark, ds)
            times.append(m["runtime_seconds"])
            read_rows = m["read_rows"]
        rows.append((n, statistics.median(times), min(times)))
        print(f"shuffle.partitions={n}: median {statistics.median(times):.1f}s")
    spark.conf.set("spark.sql.shuffle.partitions", "64")
    run_window(spark, ds)  # leave the metrics file as a normal run would
    spark.stop()
    best = min(rows, key=lambda r: r[1])
    lines = ["# Spark shuffle-partition tuning", "",
             f"Run date {ds} ({read_rows:,} landing rows read, window ds-3..ds), local[*] on the dev laptop, "
             f"median of {args.repeats} runs after a warm-up.", "",
             "| spark.sql.shuffle.partitions | median runtime (s) | best (s) |", "|---|---|---|",
             *[f"| {n} | {med:.1f} | {lo:.1f} |" for n, med, lo in rows], "",
             f"Fastest: {best[0]} partitions. Note: the run includes reading gzip CSVs (not splittable), "
             "so only the dedupe/repartition stages change with this setting.", ""]
    OUT.write_text("\n".join(lines))
    print(f"wrote {OUT}")


if __name__ == "__main__":
    main()
