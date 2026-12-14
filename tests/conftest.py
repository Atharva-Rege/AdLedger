import datetime as dt
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

WINDOW_START = dt.date(2026, 1, 1)
WINDOW_END = dt.date(2026, 2, 25)


@pytest.fixture(scope="session")
def small_config():
    from generator.generate_ads_cost import load_config
    cfg = load_config()
    cfg.update(ad_groups_per_campaign=3, keywords_per_ad_group=4, hours=4, schema_v2_from_day=5)
    return cfg


@pytest.fixture(scope="session")
def spark():
    from spark_jobs.clean_ads_cost import build_spark
    session = build_spark(shuffle_partitions=4, app_name="adledger-tests")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
