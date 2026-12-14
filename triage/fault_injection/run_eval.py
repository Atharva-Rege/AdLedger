"""Evaluate the triage agent on scripted faults.

For each fault: inject it, run the pipeline steps it affects, triage the first failure
(a failed task, or the failed dbt tests), score the answer, then restore files and
rebuild a healthy state. The agent only sees what an on-call engineer would see:
test results, sampled rows, lineage, Spark metrics, task logs; never the fault name.

Scoring: `layer` must equal the expected layer, and the root cause must mention at least
one expected keyword. A fault counts as correct only when both hold.

Needs a fully built, green pipeline first (`make all`). Takes a while: each fault runs
a full `dbt build`.

    python -m triage.fault_injection.run_eval --backend gemini
    python -m triage.fault_injection.run_eval --backend heuristic --only double_load,wrong_fx_rate
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import shutil
import tempfile
from pathlib import Path

from common import rebase
from common.config import DBT_DIR, REPO_ROOT
from common.pipeline import run_step, run_steps
from triage.fault_injection.faults import FAULTS, Ctx, Fault
from triage.triage_agent import triage

RESULTS_DIR = REPO_ROOT / "docs" / "results"


def score(fault: Fault, diagnosis: dict | None, detected: bool) -> dict:
    if not diagnosis:
        return {"detected": detected, "layer_correct": False, "cause_correct": False, "correct": False}
    text = (diagnosis.get("root_cause", "") + " " + diagnosis.get("suggested_fix", "")).lower()
    layer_ok = diagnosis.get("layer") == fault.expected_layer
    cause_ok = any(k.lower() in text for k in fault.cause_keywords)
    return {"detected": detected, "layer_correct": layer_ok, "cause_correct": cause_ok, "correct": layer_ok and cause_ok}


def run_fault(fault: Fault, ds: dt.date, backend: str, model: str | None, reports_dir: Path) -> dict:
    print(f"\n=== {fault.name}: {fault.description}", flush=True)
    ctx = Ctx(ds=ds, backup_dir=Path(tempfile.mkdtemp(prefix=f"fault_{fault.name}_")))
    diagnosis, report, triggered_by, triage_error = None, None, None, None
    try:
        fault.inject(ctx)
        for r in run_steps(fault.steps, str(ds)):  # stops at the first failing step
            if r.ok:
                continue
            triggered_by = "dbt tests" if r.step == "dbt_build" else f"task {r.step}"
            try:
                if r.step == "dbt_build":
                    diagnosis, report = triage(DBT_DIR / "target", backend, model, out_dir=reports_dir)
                else:
                    diagnosis, report = triage(backend=backend, model=model, task_failure=r.step,
                                               log_text=r.output, out_dir=reports_dir)
            except Exception as exc:  # an LLM outage scores as a miss instead of aborting the run
                print(f"  triage failed: {exc}")
                triage_error = str(exc)[:300]
            break
    finally:
        ctx.restore_all()
        shutil.rmtree(ctx.backup_dir, ignore_errors=True)
        for r in run_steps(fault.revert_steps, str(ds)):
            if not r.ok:
                print(f"  revert step {r.step} failed:\n{r.output[-2000:]}")
    result = {"fault": fault.name, "description": fault.description, "expected_layer": fault.expected_layer,
              "triggered_by": triggered_by, "triage_error": triage_error, "diagnosis": diagnosis, "report": str(Path(report).relative_to(REPO_ROOT)) if report else None,
              **score(fault, diagnosis, detected=triggered_by is not None)}
    print(f"  -> detected={result['detected']} layer={diagnosis and diagnosis.get('layer')} "
          f"correct={result['correct']}", flush=True)
    return result


def write_summary(results: list[dict], backend: str, model: str | None, ds: dt.date) -> Path:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    k, m = sum(r["correct"] for r in results), len(results)
    layer_k = sum(r["layer_correct"] for r in results)
    failed = sum(bool(r.get("triage_error")) for r in results)
    lines = [f"# Triage evaluation: {backend}{' / ' + model if model else ''}", "",
             f"Run {stamp}, faults injected on ds={ds}.", "",
             f"**Correct (layer and cause): {k} of {m}.** Layer only: {layer_k} of {m}. "
             f"Detected by the pipeline: {sum(r['detected'] for r in results)} of {m}."
             + (f" **{failed} triage call(s) failed (outage or quota) and count as misses.**" if failed else ""), "",
             "| fault | expected layer | triggered by | agent layer | layer ok | cause ok | agent root cause |",
             "|---|---|---|---|---|---|---|"]
    for r in results:
        d = r["diagnosis"] or {}
        cause = (d.get("root_cause") or "-").replace("|", "/").replace("\n", " ")
        if r.get("triage_error"):
            cause = f"triage call failed: {r['triage_error'][:100]}"
        lines.append(f"| {r['fault']} | {r['expected_layer']} | {r['triggered_by'] or 'not detected'} | "
                     f"{d.get('layer', '-')} | {'yes' if r['layer_correct'] else 'no'} | "
                     f"{'yes' if r['cause_correct'] else 'no'} | {cause[:160]} |")
    md = RESULTS_DIR / f"triage_eval_{backend}.md"
    md.write_text("\n".join(lines) + "\n")
    md.with_suffix(".json").write_text(json.dumps(results, indent=2, default=str))
    return md


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--backend", choices=["gemini", "ollama", "heuristic"], default="gemini")
    p.add_argument("--model")
    p.add_argument("--ds", type=dt.date.fromisoformat, help="day to break (default: last day of the window)")
    p.add_argument("--only", help="comma-separated fault names")
    p.add_argument("--skip-baseline", action="store_true")
    p.add_argument("--retry-failed", type=Path, metavar="EVAL_JSON",
                   help="rerun only the faults whose triage call failed in this earlier eval; keep the rest")
    args = p.parse_args()

    ds = args.ds or dt.date.fromisoformat(rebase.load()["window_end"])
    faults = [f for f in FAULTS if not args.only or f.name in args.only.split(",")]
    kept: dict[str, dict] = {}
    if args.retry_failed:
        kept = {r["fault"]: r for r in json.loads(args.retry_failed.read_text()) if not r.get("triage_error")}
        faults = [f for f in faults if f.name not in kept]
        print(f"keeping {len(kept)} results from {args.retry_failed.name}, rerunning {len(faults)}", flush=True)
    if not args.skip_baseline:
        print("baseline dbt build (must be green before injecting faults)...", flush=True)
        base = run_step("dbt_build", str(ds))
        if not base.ok:
            raise SystemExit("baseline dbt build failed; fix the pipeline first:\n" + base.output[-3000:])
    reports_dir = REPO_ROOT / "triage" / "reports" / "eval"
    rerun = {f.name: run_fault(f, ds, args.backend, args.model, reports_dir) for f in faults}
    results = [rerun.get(f.name) or kept[f.name] for f in FAULTS if f.name in rerun or f.name in kept]
    final = run_step("dbt_build", str(ds))
    print(f"\nfinal dbt build after reverting everything: {'green' if final.ok else 'FAILED'}")
    summary = write_summary(results, args.backend, args.model, ds)
    print(f"{sum(r['correct'] for r in results)} of {len(results)} correct; summary: {summary}")


if __name__ == "__main__":
    main()
