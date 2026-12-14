"""Date rebasing shared by the GA4 copy, the ads generator, and Airflow.

The GA4 sample ends on 2021-01-31. The sandbox drops partitions older than 60 days,
so we shift every date by `offset_days` so the source data ends yesterday, and keep
only the last `keep_days` days. Both sources use the same offset, so ads spend and
GA4 sessions line up on the same calendar.

    python -m common.rebase            # writes config/rebase.json (run once per rebuild)
"""
from __future__ import annotations

import argparse
import datetime as dt
import json

from common.config import REBASE_PATH

SRC_END = dt.date(2021, 1, 31)
KEEP_DAYS = 56


def compute(today: dt.date | None = None, keep_days: int = KEEP_DAYS) -> dict:
    today = today or dt.date.today()
    window_end = today - dt.timedelta(days=1)
    offset_days = (window_end - SRC_END).days
    src_start = SRC_END - dt.timedelta(days=keep_days - 1)
    return {
        "offset_days": offset_days,
        "keep_days": keep_days,
        "src_start": src_start.isoformat(),
        "src_end": SRC_END.isoformat(),
        "window_start": (src_start + dt.timedelta(days=offset_days)).isoformat(),
        "window_end": window_end.isoformat(),
        "computed_on": today.isoformat(),
    }


def load() -> dict:
    if not REBASE_PATH.exists():
        raise SystemExit(f"{REBASE_PATH} not found. Run `make rebase` first.")
    return json.loads(REBASE_PATH.read_text())


def window_dates(rebase: dict) -> list[dt.date]:
    start = dt.date.fromisoformat(rebase["window_start"])
    end = dt.date.fromisoformat(rebase["window_end"])
    return [start + dt.timedelta(days=i) for i in range((end - start).days + 1)]


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--today", type=dt.date.fromisoformat, help="pretend today is this date")
    p.add_argument("--keep-days", type=int, default=KEEP_DAYS)
    args = p.parse_args()
    rebase = compute(args.today, args.keep_days)
    REBASE_PATH.parent.mkdir(parents=True, exist_ok=True)
    REBASE_PATH.write_text(json.dumps(rebase, indent=2) + "\n")
    print(json.dumps(rebase, indent=2))


if __name__ == "__main__":
    main()
