"""PySpark ETL for the synthetic Google Ads cost files.

For a run date `ds` it reprocesses the window ds-3 .. ds, because late restatements can
change any of the last three days. Every run rewrites the whole window (dynamic
partition overwrite), so running the same ds twice gives the same output: idempotent.

A row for date X can arrive in landing files X .. X+3, so the job reads every landing
file from ds-3 to ds+3 that exists. In daily operation the later files do not exist yet;
when an old day is rerun (a backfill or an Airflow "clear"), they do, and the rerun
still produces the final, fully restated version of its dates instead of regressing them.

Steps: read v1 + v2 landing files with explicit schemas -> unify -> tag and quarantine
bad rows -> keep the window -> dedupe (latest ingested_at wins per natural key) ->
FX to USD with a broadcast join -> one Parquet file per date.

    python -m spark_jobs.clean_ads_cost --ds 2026-10-12
    python -m spark_jobs.clean_ads_cost --start 2026-08-18 --end 2026-10-12   # backfill, one session
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import shutil
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from common.config import FX_RATES_PATH, LANDING_DIR, METRICS_DIR, QUARANTINE_DIR, WAREHOUSE_DIR
from spark_jobs.schemas import FX_SCHEMA, NATURAL_KEY, OUTPUT_COLUMNS, V1_SCHEMA, V2_SCHEMA

UNIFIED_COLUMNS = ["date", "hour", "account_id", "campaign_id", "ad_group_id", "keyword_id", "device",
                   "impressions", "clicks", "conversions", "cost_amount", "currency_code", "ingested_at",
                   "landing_dt"]
CSV_OPTIONS = {
    "header": "true",
    "enforceSchema": "false",  # header must match the schema, so a renamed column fails loudly
    "mode": "PERMISSIVE",      # an unparseable field becomes null and is quarantined below
    "dateFormat": "yyyy-MM-dd",
    "timestampFormat": "yyyy-MM-dd'T'HH:mm:ssX",
}


def build_spark(shuffle_partitions: int = 64, app_name: str = "clean_ads_cost") -> SparkSession:
    return (SparkSession.builder.appName(app_name)
            .master("local[*]")
            .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
            .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")  # BigQuery reads micros, not INT96
            .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
            .config("spark.driver.memory", "2g")
            .config("spark.ui.showConsoleProgress", "false")
            # data/ is shared with the Airflow containers (another uid): keep what Spark writes editable by both
            .config("spark.hadoop.fs.permissions.umask-mode", "000")
            .getOrCreate())


def window_dates(ds: dt.date, window: int) -> list[dt.date]:
    return [ds - dt.timedelta(days=i) for i in range(window, -1, -1)]


def landing_paths(landing_dir: Path, dates: list[dt.date]) -> tuple[list[str], list[str]]:
    v1 = [str(p) for d in dates for p in sorted((landing_dir / "v1" / f"dt={d}").glob("*.csv.gz"))]
    v2 = [str(p) for d in dates for p in sorted((landing_dir / "v2" / f"dt={d}").glob("*.csv.gz"))]
    return v1, v2


def _with_landing_dt(df: DataFrame) -> DataFrame:
    return df.withColumn("landing_dt",
                         F.regexp_extract(F.input_file_name(), r"dt=(\d{4}-\d{2}-\d{2})", 1).cast("date"))


def read_unified(spark: SparkSession, v1_paths: list[str], v2_paths: list[str]) -> DataFrame:
    """Read both landing schemas and map them onto one set of columns.
    v1 cost is a decimal string; v2 cost_micros is an integer. Both become an exact
    decimal(18,6) with no float in between, so the two layouts give identical cost."""
    frames = []
    if v1_paths:
        v1 = (_with_landing_dt(spark.read.options(**CSV_OPTIONS).schema(V1_SCHEMA).csv(v1_paths))
              .withColumn("cost_amount", F.col("cost").cast("decimal(18,6)"))
              .withColumnRenamed("currency", "currency_code"))
        frames.append(v1.select(UNIFIED_COLUMNS))
    if v2_paths:
        v2 = (_with_landing_dt(spark.read.options(**CSV_OPTIONS).schema(V2_SCHEMA).csv(v2_paths))
              .withColumn("cost_amount",
                          (F.col("cost_micros").cast("decimal(24,0)") / F.lit(1_000_000)).cast("decimal(18,6)"))
              .withColumnRenamed("customer_currency_code", "currency_code"))
        frames.append(v2.select(UNIFIED_COLUMNS))
    if not frames:
        raise FileNotFoundError("no landing files found for the window")
    out = frames[0]
    for f in frames[1:]:
        out = out.unionByName(f)
    return out


def tag_invalid(df: DataFrame) -> DataFrame:
    """Attach the first failing rule as dq_reason (null means the row is valid)."""
    reason = (F.when(F.col("date").isNull(), "bad_date")
              .when(F.col("campaign_id").isNull(), "null_campaign")
              .when(F.col("hour").isNull() | ~F.col("hour").between(0, 23), "bad_hour")
              .when(F.col("clicks") < 0, "negative_clicks")
              .when(F.col("impressions") < 0, "negative_impressions")
              .when(F.col("clicks") > F.col("impressions"), "clicks_gt_impressions")
              .when(F.col("cost_amount").isNull() | (F.col("cost_amount") < 0), "bad_cost")
              .when(F.col("currency_code").isNull(), "null_currency")
              .when(F.col("ingested_at").isNull(), "bad_ingested_at"))
    return df.withColumn("dq_reason", reason)


def dedupe(df: DataFrame) -> DataFrame:
    """Exact duplicates collapse to one row and restatements resolve to the latest
    version: for each natural key keep the row with the greatest ingested_at."""
    w = Window.partitionBy(*NATURAL_KEY).orderBy(F.col("ingested_at").desc(), F.col("landing_dt").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def convert_to_usd(df: DataFrame, fx: DataFrame) -> DataFrame:
    fx = fx.withColumnRenamed("currency", "currency_code")
    return (df.join(F.broadcast(fx), ["date", "currency_code"], "left")
              .withColumn("cost_usd", (F.col("cost_amount") * F.col("usd_rate")).cast("decimal(18,6)")))


def read_fx(spark: SparkSession, fx_path: Path) -> DataFrame:
    return spark.read.options(header="true", dateFormat="yyyy-MM-dd").schema(FX_SCHEMA).csv(str(fx_path))


def run_window(spark: SparkSession, ds: dt.date, window: int = 3, *, landing_dir: Path = LANDING_DIR,
               fx_path: Path = FX_RATES_PATH, warehouse_dir: Path = WAREHOUSE_DIR,
               quarantine_dir: Path = QUARANTINE_DIR, metrics_dir: Path = METRICS_DIR) -> dict:
    started = time.time()
    dates = window_dates(ds, window)
    lo, hi = dates[0], dates[-1]
    landing_days = [lo + dt.timedelta(days=i) for i in range(2 * window + 1)]  # ds-window .. ds+window
    v1_paths, v2_paths = landing_paths(landing_dir, landing_days)

    tagged = tag_invalid(read_unified(spark, v1_paths, v2_paths)).persist()
    bad = tagged.filter("dq_reason is not null")
    valid = tagged.filter("dq_reason is null").drop("dq_reason")
    in_window = valid.filter(F.col("date").between(F.lit(lo), F.lit(hi)))

    latest = dedupe(in_window)
    converted = convert_to_usd(latest, read_fx(spark, fx_path)).persist()
    missing_fx = (converted.filter("usd_rate is null")
                  .select(*UNIFIED_COLUMNS).withColumn("dq_reason", F.lit("missing_fx_rate")))
    clean = (converted.filter("usd_rate is not null")
             .withColumn("cost_date", F.col("date"))  # partitionBy strips `date` from the files
             .select(*OUTPUT_COLUMNS, "date"))

    (clean.repartition("date")  # one task, hence one file, per date
          .write.mode("overwrite").option("partitionOverwriteMode", "dynamic")
          .partitionBy("date").parquet(str(warehouse_dir)))

    quarantine = (bad.unionByName(missing_fx)
                  .withColumnRenamed("date", "cost_date")
                  .withColumn("landing_date", F.col("landing_dt")))  # copy survives partitionBy
    (quarantine.repartition("landing_dt")
               .write.mode("overwrite").option("partitionOverwriteMode", "dynamic")
               .partitionBy("landing_dt").parquet(str(quarantine_dir)))

    written = {str(r["date"]): (r["n"], float(r["spend"] or 0))
               for r in clean.groupBy("date").agg(F.count("*").alias("n"),
                                                  F.sum("cost_usd").alias("spend")).collect()}
    for d in dates:  # a window date with no valid rows must not keep a stale partition
        if str(d) not in written:
            shutil.rmtree(warehouse_dir / f"date={d}", ignore_errors=True)

    read_rows = tagged.count()
    by_reason = {r["dq_reason"]: r["n"] for r in
                 quarantine.groupBy("dq_reason").agg(F.count("*").alias("n")).collect()}
    in_window_rows = in_window.count()
    after_dedupe = converted.count()
    metrics = {
        "ds": str(ds),
        "window_start": str(lo),
        "window_end": str(hi),
        "landing_files": v1_paths + v2_paths,
        "read_rows": read_rows,
        "quarantined_rows": sum(by_reason.values()),
        "quarantined_by_reason": dict(sorted(by_reason.items())),
        "out_of_window_rows": read_rows - (sum(by_reason.values()) - by_reason.get("missing_fx_rate", 0))
                              - in_window_rows,
        "valid_in_window_rows": in_window_rows,
        "dedupe_removed_rows": in_window_rows - after_dedupe,
        "after_dedupe_rows": after_dedupe,
        "missing_fx_rows": by_reason.get("missing_fx_rate", 0),
        "written_rows": sum(n for n, _ in written.values()),
        "written_by_date": {d: n for d, (n, _) in sorted(written.items())},
        "spend_usd_by_date": {d: round(s, 6) for d, (_, s) in sorted(written.items())},
        "shuffle_partitions": int(spark.conf.get("spark.sql.shuffle.partitions")),
        "runtime_seconds": round(time.time() - started, 2),
    }
    tagged.unpersist()
    converted.unpersist()
    out = metrics_dir / f"ds={ds}" / "counts.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(metrics, indent=2) + "\n")
    return metrics


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--ds", type=dt.date.fromisoformat)
    p.add_argument("--start", type=dt.date.fromisoformat, help="backfill: first run date")
    p.add_argument("--end", type=dt.date.fromisoformat, help="backfill: last run date")
    p.add_argument("--window", type=int, default=3, help="days before ds to reprocess")
    p.add_argument("--shuffle-partitions", type=int, default=64)
    args = p.parse_args()
    if args.ds:
        run_dates = [args.ds]
    elif args.start and args.end:
        run_dates = [args.start + dt.timedelta(days=i) for i in range((args.end - args.start).days + 1)]
    else:
        p.error("pass --ds, or --start and --end")

    spark = build_spark(args.shuffle_partitions)
    spark.sparkContext.setLogLevel("WARN")
    try:
        for ds in run_dates:
            m = run_window(spark, ds, args.window)
            print(f"ds={ds} read={m['read_rows']} quarantined={m['quarantined_rows']} "
                  f"dedupe_removed={m['dedupe_removed_rows']} written={m['written_rows']} "
                  f"runtime={m['runtime_seconds']}s")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
