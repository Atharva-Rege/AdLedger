import csv
import datetime as dt
import gzip
import json
from decimal import Decimal
from pathlib import Path

import pytest

from generator.generate_ads_cost import V1_COLS, V2_COLS
from spark_jobs.clean_ads_cost import run_window

DS = dt.date(2026, 3, 10)
D0 = str(DS)
D1 = str(DS - dt.timedelta(days=1))


def row(version="v1", **overrides):
    base = {"date": D0, "hour": 5, "account_id": "101-840-1000", "campaign_id": "cmp_101",
            "ad_group_id": "cmp_101_ag00", "keyword_id": "cmp_101_ag00_kw000", "device": "mobile",
            "impressions": 100, "clicks": 4, "currency": "USD", "conversions": 1.0,
            "ingested_at": f"{DS + dt.timedelta(days=1)}T02:00:00Z"}
    cost = overrides.pop("cost", "3.50")
    base.update(overrides)
    if version == "v1":
        base["cost"] = cost
        return {c: base[c] for c in V1_COLS}
    base["cost_micros"] = int(Decimal(cost) * 1_000_000)
    base["customer_currency_code"] = base.pop("currency")
    return {c: base[c] for c in V2_COLS}


def write_landing(root: Path, version: str, landing_day: str, rows: list[dict], header=None):
    path = root / "landing" / version / f"dt={landing_day}" / "part-0.csv.gz"
    path.parent.mkdir(parents=True, exist_ok=True)
    cols = header or (V1_COLS if version == "v1" else V2_COLS)
    with gzip.open(path, "wt", newline="") as f:
        w = csv.writer(f)
        w.writerow(cols)
        for r in rows:
            w.writerow(["" if v is None else v for v in r.values()])


def write_fx(root: Path, inr_rate=0.012) -> Path:
    path = root / "fx_rates.csv"
    lines = ["date,currency,usd_rate"]
    for i in range(10):
        d = DS - dt.timedelta(days=i)
        lines += [f"{d},USD,1.0", f"{d},INR,{inr_rate}"]
    path.write_text("\n".join(lines) + "\n")
    return path


def run(spark, root: Path, fx_path: Path | None = None):
    metrics = run_window(spark, DS, 3, landing_dir=root / "landing", fx_path=fx_path or write_fx(root),
                         warehouse_dir=root / "warehouse", quarantine_dir=root / "quarantine",
                         metrics_dir=root / "metrics")
    clean = spark.read.parquet(str(root / "warehouse")).collect()
    quarantine = spark.read.parquet(str(root / "quarantine")).collect() \
        if (root / "quarantine").exists() and any((root / "quarantine").rglob("*.parquet")) else []
    return metrics, clean, quarantine


def test_duplicate_rows_collapse_to_one(spark, tmp_path):
    write_landing(tmp_path, "v1", D0, [row(), row(), row(hour=6)])
    metrics, clean, _ = run(spark, tmp_path)
    assert len(clean) == 2
    assert metrics["dedupe_removed_rows"] == 1


def test_restated_row_with_later_ingested_at_wins(spark, tmp_path):
    write_landing(tmp_path, "v1", D1, [row(date=D1, cost="10.00", ingested_at=f"{D0}T02:00:00Z")])
    write_landing(tmp_path, "v1", D0, [row(), row(date=D1, cost="12.00", ingested_at=f"{D0}T03:00:00Z")])
    _, clean, _ = run(spark, tmp_path)
    restated = [r for r in clean if str(r["cost_date"]) == D1]
    assert len(restated) == 1
    assert restated[0]["cost_amount"] == Decimal("12.000000")


def test_rerun_of_old_day_uses_restatements_that_arrived_later(spark, tmp_path):
    later = str(DS + dt.timedelta(days=2))
    write_landing(tmp_path, "v1", D0, [row(cost="5.00")])
    write_landing(tmp_path, "v1", later, [row(cost="6.00", ingested_at=f"{later}T02:00:00Z")])
    _, clean, _ = run(spark, tmp_path)
    assert [r["cost_amount"] for r in clean] == [Decimal("6.000000")]


def test_v1_and_v2_give_identical_cost_usd(spark, tmp_path):
    for i, version in enumerate(["v1", "v2"]):
        root = tmp_path / version
        rows = [row(version, hour=h, cost=c, currency=cur)
                for h, (c, cur) in enumerate([("3.50", "USD"), ("1234.56", "INR"), ("0.01", "INR")])]
        write_landing(root, version, D0, rows)
    _, v1, _ = run(spark, tmp_path / "v1")
    _, v2, _ = run(spark, tmp_path / "v2")
    key = lambda r: r["hour"]  # noqa: E731
    assert [r["cost_usd"] for r in sorted(v1, key=key)] == [r["cost_usd"] for r in sorted(v2, key=key)]
    assert sorted(v1, key=key)[1]["cost_usd"] == Decimal("14.814720")  # 1234.56 INR * 0.012


@pytest.mark.parametrize("overrides,reason", [
    ({"campaign_id": None}, "null_campaign"),
    ({"clicks": -3}, "negative_clicks"),
    ({"clicks": 500}, "clicks_gt_impressions"),
    ({"date": "not-a-date"}, "bad_date"),
    ({"hour": 29}, "bad_hour"),
    ({"currency": "EUR"}, "missing_fx_rate"),
])
def test_bad_rows_land_in_quarantine_with_reason(spark, tmp_path, overrides, reason):
    write_landing(tmp_path, "v1", D0, [row(), row(**{"hour": 7, **overrides})])
    metrics, clean, quarantine = run(spark, tmp_path)
    assert len(clean) == 1
    assert [r["dq_reason"] for r in quarantine] == [reason]
    assert metrics["quarantined_by_reason"] == {reason: 1}


def test_rows_outside_window_are_dropped_not_quarantined(spark, tmp_path):
    old = str(DS - dt.timedelta(days=5))
    write_landing(tmp_path, "v1", D0, [row(), row(date=old)])
    metrics, clean, quarantine = run(spark, tmp_path)
    assert [str(r["cost_date"]) for r in clean] == [D0]
    assert metrics["out_of_window_rows"] == 1 and quarantine == []


def test_renamed_column_fails_loudly(spark, tmp_path):
    header = [c if c != "cost_micros" else "costMicros" for c in V2_COLS]
    write_landing(tmp_path, "v2", D0, [row("v2")], header=header)
    with pytest.raises(Exception, match="(?i)header|schema|costMicros"):
        run(spark, tmp_path)


def test_rerun_is_idempotent(spark, tmp_path):
    write_landing(tmp_path, "v1", D1, [row(date=D1), row(date=D1, hour=1)])
    write_landing(tmp_path, "v2", D0, [row("v2"), row("v2", date=D1, cost="9.99",
                                                      ingested_at=f"{D0}T05:00:00Z")])
    first_metrics, first, _ = run(spark, tmp_path)
    second_metrics, second, _ = run(spark, tmp_path)
    as_set = lambda rows: sorted(tuple(r.asDict().items()) for r in rows)  # noqa: E731
    assert as_set(first) == as_set(second)
    assert first_metrics["written_by_date"] == second_metrics["written_by_date"] == {D1: 2, D0: 1}
    files = list((tmp_path / "warehouse").rglob("*.parquet"))
    assert len(files) == 2  # one file per date
    saved = json.loads((tmp_path / "metrics" / f"ds={DS}" / "counts.json").read_text())
    assert saved["written_rows"] == 3
