"""Scripted pipeline faults for evaluating the triage agent.

Each fault breaks one layer the way it breaks in real life, names the layer a correct
diagnosis must point to, and lists keywords at least one of which a correct root cause
must mention. The description is for humans and is never shown to the agent.
"""
from __future__ import annotations

import datetime as dt
import gzip
import io
import shutil
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

import pandas as pd

from common.config import CAMPAIGN_MAP_PATH, DBT_DIR, FX_RATES_PATH, LANDING_DIR, RAW_DATASET, WAREHOUSE_DIR


@dataclass
class Ctx:
    ds: dt.date
    backup_dir: Path
    backups: dict[Path, Path] = field(default_factory=dict)

    @property
    def prev(self) -> dt.date:
        return self.ds - dt.timedelta(days=1)

    def backup(self, path: Path) -> None:
        self.backup_dir.mkdir(parents=True, exist_ok=True)
        copy = self.backup_dir / f"{len(self.backups)}_{path.name}"
        shutil.copy2(path, copy)
        self.backups[path] = copy

    def restore_all(self) -> None:
        for original, copy in self.backups.items():
            shutil.copyfile(copy, original)  # contents only: copying mtime fails on files another uid owns
        self.backups.clear()


@dataclass
class Fault:
    name: str
    description: str
    expected_layer: str
    cause_keywords: list[str]
    inject: Callable[[Ctx], None]
    steps: list[str]                  # run after inject; the first failing step is what gets triaged
    revert_steps: list[str]           # run after files are restored, to rebuild a healthy state


# ---------------------------------------------------------------- helpers

def _edit(ctx: Ctx, path: Path, old: str, new: str) -> None:
    ctx.backup(path)
    text = path.read_text()
    if old not in text:
        raise RuntimeError(f"fault injection: pattern not found in {path}: {old!r}")
    path.write_text(text.replace(old, new, 1))


def _landing_file(d: dt.date) -> Path:
    for v in ("v2", "v1"):
        p = LANDING_DIR / v / f"dt={d}" / "part-0.csv.gz"
        if p.exists():
            return p
    raise FileNotFoundError(f"no landing file for {d}; run the generator first")


def _rewrite_landing(ctx: Ctx, d: dt.date, fn: Callable[[pd.DataFrame], pd.DataFrame]) -> None:
    path = _landing_file(d)
    ctx.backup(path)
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    buf = io.StringIO()
    fn(df).to_csv(buf, index=False)
    path.write_bytes(gzip.compress(buf.getvalue().encode()))


def _bq_load_parquet(path: Path, d: dt.date, disposition: str) -> None:
    from google.cloud import bigquery

    from common.bq import client
    from common.config import project_id
    cfg = bigquery.LoadJobConfig(source_format=bigquery.SourceFormat.PARQUET, write_disposition=disposition)
    with open(path, "rb") as f:
        client().load_table_from_file(f, f"{project_id()}.{RAW_DATASET}.ads_cost${d:%Y%m%d}", job_config=cfg).result()


# ---------------------------------------------------------------- the faults

def inject_double_load(ctx: Ctx) -> None:
    # a retried loader that used WRITE_APPEND instead of WRITE_TRUNCATE
    path = next((WAREHOUSE_DIR / f"date={ctx.ds}").glob("*.parquet"))
    _bq_load_parquet(path, ctx.ds, "WRITE_APPEND")


def inject_dropped_partition(ctx: Ctx) -> None:
    # a partition replaced by an empty file (e.g. a load that ran before Spark finished)
    import pyarrow.parquet as pq
    src = next((WAREHOUSE_DIR / f"date={ctx.prev}").glob("*.parquet"))
    empty = ctx.backup_dir / "empty.parquet"
    ctx.backup_dir.mkdir(parents=True, exist_ok=True)
    pq.write_table(pq.read_schema(src).empty_table(), empty)
    _bq_load_parquet(empty, ctx.prev, "WRITE_TRUNCATE")


def inject_wrong_fx(ctx: Ctx) -> None:
    # the FX feed published INR per USD instead of USD per INR for one day
    ctx.backup(FX_RATES_PATH)
    fx = pd.read_csv(FX_RATES_PATH)
    mask = (fx["date"] == str(ctx.ds)) & (fx["currency"] == "INR")
    fx.loc[mask, "usd_rate"] = (1 / fx.loc[mask, "usd_rate"]).round(4)
    fx.to_csv(FX_RATES_PATH, index=False)


def inject_renamed_column(ctx: Ctx) -> None:
    # the upstream export renamed a column without notice
    def rename(df):
        return df.rename(columns={"cost_micros": "costMicros", "cost": "cost_value"})
    _rewrite_landing(ctx, ctx.ds, rename)


def inject_timezone_shift(ctx: Ctx) -> None:
    # the export switched from account time zone to UTC+5 and now emits hours 5..28
    def shift(df):
        df["hour"] = (pd.to_numeric(df["hour"], errors="coerce").fillna(0).astype(int) + 5).astype(str)
        return df
    _rewrite_landing(ctx, ctx.ds, shift)


def inject_missing_campaign(ctx: Ctx) -> None:
    # someone cleaned up the seed and deleted a live paid campaign
    ctx.backup(CAMPAIGN_MAP_PATH)
    seed = pd.read_csv(CAMPAIGN_MAP_PATH, keep_default_na=False)
    seed[seed["campaign_id"] != "cmp_101"].to_csv(CAMPAIGN_MAP_PATH, index=False)


def inject_stg_cost_without_fx(ctx: Ctx) -> None:
    # a refactor of the staging model used the local-currency amount as USD
    _edit(ctx, DBT_DIR / "models/staging/stg_ads__cost.sql", "    cost.cost_usd,", "    cost.cost_amount as cost_usd,")


def inject_attribution_inner_join(ctx: Ctx) -> None:
    # left join turned into inner join: orders without a qualifying session disappear
    _edit(ctx, DBT_DIR / "models/intermediate/int_attribution_last_touch.sql",
          "left join last_touch", "inner join last_touch")


def inject_scd2_overlap(ctx: Ctx) -> None:
    # off-by-one in valid_to: consecutive versions share a day
    _edit(ctx, DBT_DIR / "models/marts/dim_user.sql",
          "coalesce(date_sub(lead(valid_from) over w, interval 1 day), date '9999-12-31')",
          "coalesce(lead(valid_from) over w, date '9999-12-31')")


def no_op(ctx: Ctx) -> None:
    pass


FAULTS: list[Fault] = [
    Fault("spark_dedupe_removed", "Spark dedupe step is a no-op (code regression)", "spark",
          ["dedup", "duplicate", "restatement", "window"], no_op,
          ["spark_no_dedupe", "load", "dbt_build"], ["spark", "load"]),
    Fault("double_load", "partition loaded twice with WRITE_APPEND", "load",
          ["load", "append", "twice", "double"], inject_double_load,
          ["dbt_build"], ["load"]),
    Fault("dropped_partition", "yesterday's partition replaced with an empty file", "load",
          ["partition", "missing", "empty", "dropped", "zero rows", "0 rows"], inject_dropped_partition,
          ["dbt_build"], ["load"]),
    Fault("wrong_fx_rate", "INR rate inverted for one day in the FX feed", "seed",
          ["fx", "exchange", "usd_rate", "rate"], inject_wrong_fx,
          ["spark", "load", "dbt_build"], ["spark", "load", "dbt_seed"]),
    Fault("renamed_column", "landing file renamed the cost column", "generator",
          ["header", "column", "schema", "renam"], inject_renamed_column,
          ["spark"], ["generate", "spark", "load"]),
    Fault("timezone_shift", "landing file hours shifted by +5 (time zone change)", "generator",
          ["hour", "time zone", "timezone", "shift", "utc"], inject_timezone_shift,
          ["spark", "load", "dbt_build"], ["generate", "spark", "load"]),
    Fault("campaign_missing_from_seed", "paid campaign cmp_101 (<Other>) deleted from campaign_map", "seed",
          ["campaign_map", "seed", "cmp_101", "missing campaign", "<other>"], inject_missing_campaign,
          ["dbt_build"], ["dbt_seed"]),
    Fault("staging_skips_fx", "stg_ads__cost uses cost_amount as cost_usd", "dbt_model",
          ["stg_ads__cost", "cost_amount", "conversion", "currency"], inject_stg_cost_without_fx,
          ["dbt_build"], []),
    Fault("attribution_inner_join", "last-touch model drops direct-fallback orders", "dbt_model",
          ["int_attribution_last_touch", "inner join", "direct", "fallback", "join"], inject_attribution_inner_join,
          ["dbt_build"], []),
    Fault("scd2_valid_to_overlap", "dim_user valid_to off by one day", "dbt_model",
          ["dim_user", "valid_to", "overlap", "scd"], inject_scd2_overlap,
          ["dbt_build"], []),
]
