"""Create the datasets (raw, analytics, dq) and the raw tables. Safe to rerun.

    python -m loaders.setup_bigquery
"""
from pathlib import Path

from common.bq import client
from common.config import ANALYTICS_DATASET, BQ_LOCATION, DQ_DATASET, RAW_DATASET, project_id


def main() -> None:
    from google.cloud import bigquery
    bq = client()
    project = project_id()
    for name in (RAW_DATASET, ANALYTICS_DATASET, DQ_DATASET):
        ds = bigquery.Dataset(f"{project}.{name}")
        ds.location = BQ_LOCATION
        bq.create_dataset(ds, exists_ok=True)
        print(f"dataset {project}.{name} ok")
    ddl = Path(__file__).with_name("ddl.sql").read_text().format(project=project, raw=RAW_DATASET, dq=DQ_DATASET)
    bq.query(ddl).result()  # multi-statement script
    print("raw tables ok")


if __name__ == "__main__":
    main()
