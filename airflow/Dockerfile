FROM quay.io/astronomer/astro-runtime:12.12.0-python-3.11

# dbt lives in its own virtualenv so its pins never fight Airflow's.
RUN python -m venv /usr/local/airflow/dbt_venv \
 && /usr/local/airflow/dbt_venv/bin/pip install --no-cache-dir "dbt-bigquery>=1.10,<2"
ENV DBT_BIN=/usr/local/airflow/dbt_venv/bin/dbt
