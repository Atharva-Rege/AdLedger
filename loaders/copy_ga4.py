"""Copy the GA4 public sample into raw.ga4_events with dates rebased so the data ends
yesterday (the sandbox expires partitions after 60 days). One CTAS, which is DDL and
therefore allowed on the sandbox. Keeps only the last `keep_days` source days.

    python -m loaders.copy_ga4            # prints the dry-run size, then runs
"""
import argparse
import datetime as dt

from common import rebase
from common.bq import client, dry_run_bytes, human_bytes
from common.config import RAW_DATASET, project_id

SOURCE = "bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_*"


def build_sql(project: str, rb: dict) -> str:
    src_start = dt.date.fromisoformat(rb["src_start"]).strftime("%Y%m%d")
    src_end = dt.date.fromisoformat(rb["src_end"]).strftime("%Y%m%d")
    offset = int(rb["offset_days"])
    label = f"{rb['src_start']}..{rb['src_end']}"
    return f"""
create or replace table `{project}.{RAW_DATASET}.ga4_events`
partition by event_dt
cluster by event_name, user_pseudo_id
options (description = 'GA4 obfuscated sample ecommerce events {label}, dates shifted by {offset} days')
as
select
  date_add(parse_date('%Y%m%d', event_date), interval {offset} day) as event_dt,
  timestamp_add(timestamp_micros(event_timestamp), interval {offset} day) as event_ts,
  * except (event_date)
from `{SOURCE}`
where _table_suffix between '{src_start}' and '{src_end}'
"""


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()
    rb = rebase.load()
    sql = build_sql(project_id(), rb)
    bq = client()
    print(f"dry run: {human_bytes(dry_run_bytes(bq, sql))} scanned, offset_days={rb['offset_days']}")
    if args.dry_run:
        print(sql)
        return
    job = bq.query(sql)
    job.result()
    table = bq.get_table(f"{project_id()}.{RAW_DATASET}.ga4_events")
    print(f"raw.ga4_events: {table.num_rows:,} rows, {human_bytes(table.num_bytes)}, "
          f"window {rb['window_start']}..{rb['window_end']}")


if __name__ == "__main__":
    main()
