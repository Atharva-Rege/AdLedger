"""AdLedger daily pipeline.

generate_ads_cost(ds) -> spark_clean(ds, window=3) -> load_partitions(ds-3..ds)
    -> latest_only -> dbt_build -> publish_dq_results
                               \\-> llm_triage, fail_run_if_dbt_failed (only when dbt_build fails)

Every task is idempotent: the generator is deterministic per day, Spark rewrites the
whole ds-3..ds window, and the loader replaces partitions with WRITE_TRUNCATE. So a
backfill or a rerun of any day converges to the same tables.

dbt runs only for the most recent interval (latest_only): during a 56-day backfill the
warehouse is rebuilt once at the end instead of 56 times, which keeps the sandbox's
1 TB/month query quota safe. Any task that fails after its retries triggers the triage
agent through on_failure_callback; failed dbt tests are triaged by the llm_triage task.
"""
from __future__ import annotations

import json
import os
import subprocess
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.latest_only import LatestOnlyOperator
from airflow.utils.trigger_rule import TriggerRule

REPO = Path(os.environ.get("ADLEDGER_HOME", "/usr/local/airflow/adledger"))
DBT = os.environ.get("DBT_BIN", "dbt")
REBASE = REPO / "config" / "rebase.json"
# umask so files written into the host bind mount stay editable by your host user
PREFIX = f"set -euo pipefail; umask 0000; cd {REPO}; "


def _start_date() -> datetime:
    if REBASE.exists():
        return datetime.fromisoformat(json.loads(REBASE.read_text())["window_start"])
    return datetime(2026, 1, 1)


def triage_task_failure(context) -> None:
    """Draft a root-cause note for a task that failed after all retries."""
    ti = context["task_instance"]
    if ti.task_id in ("dbt_build", "llm_triage", "fail_run_if_dbt_failed"):
        return  # dbt test failures go through the llm_triage task with full test context
    log_dir = Path(os.environ.get("AIRFLOW_HOME", "/usr/local/airflow")) / "logs" / f"dag_id={ti.dag_id}" \
        / f"run_id={ti.run_id}" / f"task_id={ti.task_id}"
    logs = sorted(log_dir.glob("attempt=*.log"))
    cmd = ["python", "-m", "triage.triage_agent", "--task-failure", ti.task_id,
           "--error-text", str(context.get("exception"))[:2000]]
    if logs:
        cmd += ["--log-file", str(logs[-1])]
    subprocess.run(cmd, cwd=REPO, check=False, timeout=600)


default_args = {
    "owner": "adledger",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": triage_task_failure,
}

with DAG(
    dag_id="adledger_daily",
    description="Ads cost ETL (Spark) + GA4 ELT (dbt on BigQuery) with data-quality gates",
    schedule="@daily",
    start_date=_start_date(),
    catchup=True,
    max_active_runs=1,
    default_args=default_args,
    tags=["adledger"],
    doc_md=__doc__,
) as dag:
    generate = BashOperator(
        task_id="generate_ads_cost",
        bash_command=PREFIX + "python -m generator.generate_ads_cost --ds {{ ds }}",
    )
    spark_clean = BashOperator(
        task_id="spark_clean",
        bash_command=PREFIX + "python -m spark_jobs.clean_ads_cost --ds {{ ds }} --window 3",
        execution_timeout=timedelta(minutes=30),
    )
    load = BashOperator(
        task_id="load_partitions",
        bash_command=PREFIX + "python -m loaders.load_partition --ds {{ ds }} --window 3",
    )
    latest_only = LatestOnlyOperator(task_id="latest_only")
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=PREFIX + f"cd dbt && ([ -d dbt_packages/dbt_utils ] || {DBT} deps) "
                              f"&& ({DBT} source freshness --profiles-dir . || echo 'stale source, see above') "
                              f"&& {DBT} build --profiles-dir .",
        retries=0,  # a failing test is not transient; retrying only burns query quota
        execution_timeout=timedelta(minutes=45),
    )
    publish = BashOperator(
        task_id="publish_dq_results",
        bash_command=PREFIX + "python -m loaders.publish_dq_results",
        trigger_rule=TriggerRule.NONE_SKIPPED,  # publish after a failed build too
    )
    llm_triage = BashOperator(
        task_id="llm_triage",
        bash_command=PREFIX + "python -m triage.triage_agent --backend ${ADLEDGER_TRIAGE_BACKEND:-gemini}",
        trigger_rule=TriggerRule.ONE_FAILED,
        retries=0,
    )

    # publish and llm_triage "handle" a dbt failure, so without this the run would end green
    fail_run = BashOperator(
        task_id="fail_run_if_dbt_failed",
        bash_command="echo 'dbt build failed: see the llm_triage report in triage/reports/'; exit 1",
        trigger_rule=TriggerRule.ONE_FAILED,
        retries=0,
    )

    generate >> spark_clean >> load >> latest_only >> dbt_build >> [publish, llm_triage, fail_run]
