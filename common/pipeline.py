"""Run pipeline steps as subprocesses (the same commands Airflow and the Makefile run).
Used by the idempotency check and the triage fault-injection evaluation."""
from __future__ import annotations

import os
import subprocess
import sys
from dataclasses import dataclass

from common.config import DBT_DIR, REPO_ROOT

PY = sys.executable
DBT = os.environ.get("DBT_BIN", os.path.join(os.path.dirname(PY), "dbt"))


@dataclass
class StepResult:
    step: str
    returncode: int
    output: str

    @property
    def ok(self) -> bool:
        return self.returncode == 0


def commands(ds: str) -> dict[str, tuple[list[str], str]]:
    root, dbt = str(REPO_ROOT), str(DBT_DIR)
    return {
        "generate": ([PY, "-m", "generator.generate_ads_cost", "--ds", ds], root),
        "spark": ([PY, "-m", "spark_jobs.clean_ads_cost", "--ds", ds], root),
        "spark_no_dedupe": ([PY, "-m", "triage.fault_injection.spark_with_fault", "--fault", "no_dedupe",
                             "--ds", ds], root),
        "load": ([PY, "-m", "loaders.load_partition", "--ds", ds], root),
        "dbt_seed": ([DBT, "seed", "--profiles-dir", "."], dbt),
        "dbt_build": ([DBT, "build", "--profiles-dir", "."], dbt),
        "publish_dq": ([PY, "-m", "loaders.publish_dq_results"], root),
    }


def run_step(step: str, ds: str, extra_args: list[str] | None = None, echo: bool = True) -> StepResult:
    cmd, cwd = commands(ds)[step]
    if echo:
        print(f"  $ {' '.join(cmd + (extra_args or []))}", flush=True)
    proc = subprocess.run(cmd + (extra_args or []), cwd=cwd, capture_output=True, text=True)
    return StepResult(step, proc.returncode, proc.stdout + proc.stderr)


def run_steps(steps: list[str], ds: str, stop_on_error: bool = True) -> list[StepResult]:
    results = []
    for step in steps:
        r = run_step(step, ds)
        results.append(r)
        if not r.ok and stop_on_error:
            break
    return results
