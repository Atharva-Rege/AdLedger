import datetime as dt
import gzip

import pandas as pd
import pytest

from generator.generate_ads_cost import V1_COLS, V2_COLS, AdsCostGenerator
from tests.conftest import WINDOW_END, WINDOW_START


@pytest.fixture
def gen(small_config):
    return AdsCostGenerator(small_config, WINDOW_START, WINDOW_END)


def test_deterministic_with_seed(small_config):
    day = WINDOW_START + dt.timedelta(days=3)
    a = AdsCostGenerator(small_config, WINDOW_START, WINDOW_END).file_rows(day)[1]
    b = AdsCostGenerator(small_config, WINDOW_START, WINDOW_END).file_rows(day)[1]
    pd.testing.assert_frame_equal(a, b)


def test_written_files_are_byte_identical(gen, tmp_path):
    day = WINDOW_START + dt.timedelta(days=2)
    first = gzip.decompress(gen.write_day(day, tmp_path).read_bytes())
    second = gzip.decompress(gen.write_day(day, tmp_path).read_bytes())
    assert first == second


def test_duplicate_rate_is_roughly_right(small_config):
    cfg = dict(small_config, ad_groups_per_campaign=10, keywords_per_ad_group=20, hours=24,
               bad_row_rate=0.0, restatement_days=0)
    rows = AdsCostGenerator(cfg, WINDOW_START, WINDOW_END).file_rows(WINDOW_START)[1]
    dup_share = rows.duplicated().sum() / len(rows)
    assert dup_share == pytest.approx(cfg["duplicate_rate"], rel=0.15)


def test_v2_files_appear_only_after_cutover(gen, small_config, tmp_path):
    cutover = small_config["schema_v2_from_day"]
    for i in range(cutover + 2):
        gen.write_day(WINDOW_START + dt.timedelta(days=i), tmp_path)
    v1_days = sorted(p.name for p in (tmp_path / "v1").iterdir())
    v2_days = sorted(p.name for p in (tmp_path / "v2").iterdir())
    assert len(v1_days) == cutover and len(v2_days) == 2
    assert max(v1_days) < min(v2_days)


def test_schemas_match_contract(gen, small_config):
    assert list(gen.file_rows(WINDOW_START)[1].columns) == V1_COLS
    v2_day = WINDOW_START + dt.timedelta(days=small_config["schema_v2_from_day"])
    version, rows = gen.file_rows(v2_day)
    assert version == "v2" and list(rows.columns) == V2_COLS
    assert rows["cost_micros"].dtype == "int64"


def test_restatements_cover_previous_days_with_later_ingestion(gen, small_config):
    day = WINDOW_START + dt.timedelta(days=4)
    rows = gen.file_rows(day)[1]
    valid_dates = rows[rows["date"] != "not-a-date"]["date"]
    expected = {str(day - dt.timedelta(days=i)) for i in range(small_config["restatement_days"] + 1)}
    assert set(valid_dates) == expected
    first_delivery = gen.file_rows(day - dt.timedelta(days=1))[1]["ingested_at"].max()
    assert rows.loc[rows["date"] == str(day - dt.timedelta(days=1)), "ingested_at"].min() > first_delivery


def test_no_restatements_before_window_start(gen):
    rows = gen.file_rows(WINDOW_START)[1]
    assert set(rows["date"]) <= {str(WINDOW_START), "not-a-date"}


def test_bad_rows_are_injected(small_config):
    gen = AdsCostGenerator(dict(small_config, bad_row_rate=0.2), WINDOW_START, WINDOW_END)
    rows = gen.file_rows(WINDOW_START + dt.timedelta(days=1))[1]
    assert rows["campaign_id"].isna().any()
    assert (rows["clicks"] < 0).any()
    assert (rows["date"] == "not-a-date").any()
    assert (rows["clicks"] > rows["impressions"]).any()


def test_fx_rates_cover_window(gen):
    fx = gen.fx_rates
    assert set(fx["currency"]) == {"USD", "INR"}
    assert fx["date"].nunique() == (WINDOW_END - WINDOW_START).days + 1
    assert (fx.loc[fx["currency"] == "USD", "usd_rate"] == 1.0).all()
    inr = fx.loc[fx["currency"] == "INR", "usd_rate"]
    assert inr.between(0.009, 0.015).all()
