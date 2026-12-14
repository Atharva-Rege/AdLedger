"""Synthetic Google Ads cost generator.

Writes one gzipped CSV per landing day:

    data/landing/ads_cost/v1/dt=YYYY-MM-DD/part-0.csv.gz   (before the schema cutover)
    data/landing/ads_cost/v2/dt=YYYY-MM-DD/part-0.csv.gz   (from `schema_v2_from_day` on)

and the FX seed dbt/seeds/fx_rates.csv. The data is messy on purpose: exact
duplicates, late restatements for the previous `restatement_days` days, bad rows,
mixed currencies, and a v1 -> v2 schema change (cost -> cost_micros,
currency -> customer_currency_code), the way the real Google Ads API reports cost.

    python -m generator.generate_ads_cost --all
    python -m generator.generate_ads_cost --ds 2026-10-12
"""
from __future__ import annotations

import argparse
import datetime as dt
import shutil
from functools import cached_property
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.csv as pacsv
import yaml

from common import rebase as rebase_mod
from common.config import CAMPAIGN_SESSIONS_CACHE, FX_RATES_PATH, LANDING_DIR, REPO_ROOT

DEFAULT_CONFIG = Path(__file__).with_name("config.yaml")

KEY_COLS = ["date", "hour", "account_id", "campaign_id", "ad_group_id", "keyword_id", "device"]
V1_COLS = KEY_COLS + ["impressions", "clicks", "cost", "currency", "conversions", "ingested_at"]
V2_COLS = KEY_COLS + ["impressions", "clicks", "cost_micros", "customer_currency_code", "conversions", "ingested_at"]
BAD_ROW_TYPES = ["null_campaign", "negative_clicks", "bad_date", "clicks_gt_impressions"]
ISO_NUMERIC = {"USD": "840", "INR": "356"}  # used to build realistic-looking account ids

# stream ids keep the random draws for different purposes independent of each other
_BASE, _RESTATE, _DUP, _BAD, _INGEST = 1, 2, 3, 4, 5


def load_config(path: Path = DEFAULT_CONFIG) -> dict:
    return yaml.safe_load(Path(path).read_text())


class AdsCostGenerator:
    def __init__(self, cfg: dict, window_start: dt.date, window_end: dt.date,
                 sessions: pd.DataFrame | None = None):
        self.cfg = cfg
        self.window_start = window_start
        self.window_end = window_end
        self.seed = int(cfg["seed"])
        campaigns = pd.read_csv(REPO_ROOT / cfg["campaigns_file"], keep_default_na=False)
        paid = campaigns["is_paid"].astype(str).str.lower() == "true"
        self.campaigns = campaigns[paid].reset_index(drop=True)
        if self.campaigns.empty:
            raise ValueError("campaign_map has no is_paid = true campaigns to generate spend for")
        self.sessions = sessions

    # ---------- static dimensions (same every day) ----------

    @cached_property
    def dims(self) -> pd.DataFrame:
        """One row per (campaign, ad group, keyword, device, hour) with its share of the
        campaign's daily traffic. Built once and reused for every day."""
        cfg = self.cfg
        rng = np.random.default_rng([self.seed, 0])
        n_c, n_a, n_k = len(self.campaigns), cfg["ad_groups_per_campaign"], cfg["keywords_per_ad_group"]
        devices, n_h = cfg["devices"], cfg["hours"]
        shape = (n_c, n_a, n_k, len(devices), n_h)
        c, a, k, d, h = np.unravel_index(np.arange(int(np.prod(shape))), shape)

        currencies = list(cfg["currency_mix"])
        cur_of_adgroup = rng.choice(len(currencies), size=(n_c, n_a), p=list(cfg["currency_mix"].values()))

        adgroup_w = rng.dirichlet(np.full(n_a, 2.0), size=n_c)                 # (n_c, n_a)
        kw_w = 1.0 / np.arange(1, n_k + 1) ** 0.8                               # zipf-ish long tail
        kw_w = np.stack([rng.permutation(kw_w) for _ in range(n_c * n_a)]).reshape(n_c, n_a, n_k)
        kw_w /= kw_w.sum(axis=2, keepdims=True)
        dev_w = np.array([cfg["device_weights"][x] for x in devices], dtype=float)
        dev_w /= dev_w.sum()
        hour_w = 0.35 + np.sin(np.pi * np.clip(np.arange(n_h) - 6, 0, 18) / 18) ** 2  # evening peak
        hour_w /= hour_w.sum()
        weight = adgroup_w[c, a] * kw_w[c, a, k] * dev_w[d] * hour_w[h]

        camp_ids = self.campaigns["campaign_id"].to_numpy()
        cur_idx = cur_of_adgroup[c, a]
        cur = np.array(currencies)[cur_idx]
        account_id = np.array([f"{101 + ci:03d}-{ISO_NUMERIC[cur_name]}-{1000 + ci:04d}"
                               for ci in range(n_c) for cur_name in currencies]).reshape(n_c, len(currencies))
        ag_ids = np.array([f"{camp_ids[ci]}_ag{ai:02d}" for ci in range(n_c) for ai in range(n_a)]).reshape(n_c, n_a)
        kw_ids = np.array([f"{ag_ids[ci, ai]}_kw{ki:03d}" for ci in range(n_c) for ai in range(n_a)
                           for ki in range(n_k)]).reshape(n_c, n_a, n_k)
        return pd.DataFrame({
            "c_idx": c,
            "hour": h.astype(np.int64),
            "account_id": account_id[c, cur_idx],
            "campaign_id": camp_ids[c],
            "ad_group_id": ag_ids[c, a],
            "keyword_id": kw_ids[c, a, k],
            "device": np.array(devices)[d],
            "currency": cur,
            "weight": weight,
        })

    @cached_property
    def fx_rates(self) -> pd.DataFrame:
        """Daily USD rate per currency (synthetic): INR is a smooth random walk."""
        rng = np.random.default_rng([self.seed, 99])
        days = pd.date_range(self.window_start, self.window_end, freq="D").date
        walk = np.exp(np.cumsum(rng.normal(0.0, self.cfg["fx_daily_vol"], len(days))))
        inr = np.round(walk / self.cfg["inr_per_usd"], 8)
        frames = [pd.DataFrame({"date": days, "currency": "USD", "usd_rate": 1.0}),
                  pd.DataFrame({"date": days, "currency": "INR", "usd_rate": inr})]
        return pd.concat(frames).sort_values(["date", "currency"]).reset_index(drop=True)

    def _usd_rate(self, d: dt.date) -> dict[str, float]:
        day = self.fx_rates[self.fx_rates["date"] == d]
        return dict(zip(day["currency"], day["usd_rate"]))

    def _sessions_for(self, d: dt.date) -> np.ndarray:
        names = self.campaigns["campaign_name"]
        floor = self.cfg["min_sessions_per_day"]
        if self.sessions is not None:
            day = self.sessions[self.sessions["date"] == d].set_index("campaign_name")["sessions"]
            return np.maximum(names.map(day).fillna(0).to_numpy(dtype=float), floor)
        rng = np.random.default_rng([self.seed, d.toordinal(), 7])
        weekly = 1.0 + 0.15 * np.cos(2 * np.pi * d.weekday() / 7)
        base = self.cfg["synthetic_sessions_per_day"] * weekly
        return np.maximum(base * rng.lognormal(0.0, 0.2, len(names)), floor)

    # ---------- per-day generation ----------

    def schema_version(self, landing_day: dt.date) -> str:
        return "v2" if (landing_day - self.window_start).days >= self.cfg["schema_v2_from_day"] else "v1"

    def base_rows(self, d: dt.date) -> pd.DataFrame:
        """The 'true' first delivery of day d's cost rows. Deterministic in d."""
        cfg, dims = self.cfg, self.dims
        rng = np.random.default_rng([self.seed, d.toordinal(), _BASE])
        n = len(dims)
        clicks_target = self._sessions_for(d) * cfg["clicks_per_session"] * rng.lognormal(0, 0.1, len(self.campaigns))
        # weight sums to 1 within a campaign, so expected impressions add up to clicks_target / ctr
        lam = clicks_target[dims["c_idx"].to_numpy()] / cfg["ctr"] * dims["weight"].to_numpy()
        impressions = rng.poisson(lam)
        cell_ctr = np.clip(cfg["ctr"] * rng.lognormal(0, 0.25, n), 0, 0.5)
        clicks = rng.binomial(impressions, cell_ctr)
        cost_usd = clicks * cfg["avg_cpc_usd"] * rng.lognormal(0, 0.35, n)
        conversions = rng.binomial(clicks, cfg["cvr"]).astype(float)
        out = dims.drop(columns=["c_idx", "weight"]).copy()
        out.insert(0, "date", d.isoformat())
        out["impressions"] = impressions.astype(np.int64)
        out["clicks"] = clicks.astype(np.int64)
        out["cost_usd_true"] = cost_usd
        out["conversions"] = conversions
        return out

    def _to_local_cost(self, frame: pd.DataFrame, d: dt.date) -> pd.Series:
        rate = frame["currency"].map(self._usd_rate(d))
        return (frame["cost_usd_true"] / rate).round(2)

    def file_rows(self, landing_day: dt.date) -> tuple[str, pd.DataFrame]:
        """Everything that arrives in the landing file for `landing_day`."""
        cfg = self.cfg
        ingest_rng = np.random.default_rng([self.seed, landing_day.toordinal(), _INGEST])
        ingested_at = dt.datetime.combine(landing_day + dt.timedelta(days=1), dt.time(2, 0)) \
            + dt.timedelta(minutes=int(ingest_rng.integers(0, 50)))

        base = self.base_rows(landing_day)
        base["cost"] = self._to_local_cost(base, landing_day)
        base["ingested_at"] = ingested_at
        parts = [base]

        for lag in range(1, cfg["restatement_days"] + 1):
            x = landing_day - dt.timedelta(days=lag)
            if x < self.window_start:
                continue
            rng = np.random.default_rng([self.seed, landing_day.toordinal(), x.toordinal(), _RESTATE])
            prior = self.base_rows(x)
            restated = prior[rng.random(len(prior)) < cfg["restatement_rate"]].copy()
            j = cfg["restatement_cost_jitter"]
            restated["cost_usd_true"] *= rng.uniform(1 - j, 1 + j, len(restated))
            restated["cost"] = self._to_local_cost(restated, x)
            restated["ingested_at"] = ingested_at + dt.timedelta(seconds=lag)
            parts.append(restated)

        rows = pd.concat(parts, ignore_index=True)

        rng = np.random.default_rng([self.seed, landing_day.toordinal(), _DUP])
        dups = rows[rng.random(len(rows)) < cfg["duplicate_rate"]]
        rows = pd.concat([rows, dups], ignore_index=True)

        rng = np.random.default_rng([self.seed, landing_day.toordinal(), _BAD])
        n_bad = int(round(cfg["bad_row_rate"] * len(rows)))
        bad_idx = rng.choice(len(rows), size=n_bad, replace=False)
        bad_type = rng.integers(0, len(BAD_ROW_TYPES), size=n_bad)
        rows["campaign_id"] = rows["campaign_id"].astype(object)
        for t, name in enumerate(BAD_ROW_TYPES):
            idx = bad_idx[bad_type == t]
            if name == "null_campaign":
                rows.loc[idx, "campaign_id"] = None
            elif name == "negative_clicks":
                rows.loc[idx, "clicks"] = -rows.loc[idx, "clicks"] - 1
            elif name == "bad_date":
                rows.loc[idx, "date"] = "not-a-date"
            elif name == "clicks_gt_impressions":
                rows.loc[idx, "clicks"] = rows.loc[idx, "impressions"] + 1

        rows["ingested_at"] = rows["ingested_at"].map(lambda t: t.strftime("%Y-%m-%dT%H:%M:%SZ"))
        version = self.schema_version(landing_day)
        if version == "v1":
            return version, rows[V1_COLS]
        rows["cost_micros"] = (rows["cost"] * 1_000_000).round().astype(np.int64)
        rows = rows.rename(columns={"currency": "customer_currency_code"})
        return version, rows[V2_COLS]

    def write_day(self, landing_day: dt.date, out_dir: Path = LANDING_DIR) -> Path:
        for v in ("v1", "v2"):  # idempotent: a rerun replaces the day in either layout
            shutil.rmtree(out_dir / v / f"dt={landing_day}", ignore_errors=True)
        version, rows = self.file_rows(landing_day)
        path = out_dir / version / f"dt={landing_day}" / "part-0.csv.gz"
        path.parent.mkdir(parents=True, exist_ok=True)
        table = pa.Table.from_pandas(rows, preserve_index=False)
        with pa.CompressedOutputStream(str(path), "gzip") as stream:
            pacsv.write_csv(table, stream)
        return path

    def write_fx(self, path: Path = FX_RATES_PATH) -> Path:
        path.parent.mkdir(parents=True, exist_ok=True)
        self.fx_rates.to_csv(path, index=False)
        return path


def load_sessions_cache(path: Path = CAMPAIGN_SESSIONS_CACHE) -> pd.DataFrame | None:
    if not path.exists():
        return None
    df = pd.read_csv(path, keep_default_na=False)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    return df


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    which = p.add_mutually_exclusive_group(required=True)
    which.add_argument("--ds", type=dt.date.fromisoformat, help="generate one landing day")
    which.add_argument("--all", action="store_true", help="generate every day in the rebased window")
    which.add_argument("--fx-only", action="store_true", help="only write dbt/seeds/fx_rates.csv")
    p.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    p.add_argument("--out-dir", type=Path, default=LANDING_DIR)
    args = p.parse_args()

    rebase = rebase_mod.load()
    gen = AdsCostGenerator(load_config(args.config),
                           dt.date.fromisoformat(rebase["window_start"]),
                           dt.date.fromisoformat(rebase["window_end"]),
                           load_sessions_cache())
    print(f"wrote {gen.write_fx()}")
    if args.fx_only:
        return
    days = rebase_mod.window_dates(rebase) if args.all else [args.ds]
    for d in days:
        if not gen.window_start <= d <= gen.window_end:
            raise SystemExit(f"{d} is outside the rebased window {gen.window_start}..{gen.window_end}")
        print(f"wrote {gen.write_day(d, args.out_dir)}")


if __name__ == "__main__":
    main()
