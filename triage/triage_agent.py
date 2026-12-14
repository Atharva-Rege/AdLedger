"""LLM triage for failed data tests and failed pipeline tasks.

1. Read dbt's target/run_results.json and keep failed / warned / errored tests.
2. For each one, take the compiled SQL, run it with LIMIT 20 to sample failing rows,
   and collect the upstream lineage from manifest.json.
3. Add the most recent Spark metrics files (row counts per stage).
4. Ask an LLM (Gemini API or a local Ollama model) for a structured answer: likely root
   cause, pipeline layer, suggested fix, confidence.
5. Write a markdown note to triage/reports/ and optionally open a GitHub issue.

A rule-based backend (`--backend heuristic`) gives a no-LLM baseline for the evaluation.

    python -m triage.triage_agent --backend gemini            # needs GEMINI_API_KEY
    python -m triage.triage_agent --backend ollama --model llama3.1:8b
    python -m triage.triage_agent --task-failure spark_clean --log-file /tmp/spark.log
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import subprocess
import time
import urllib.error
import urllib.request
from dataclasses import asdict, dataclass, field
from pathlib import Path

from common.config import DBT_DIR, METRICS_DIR, REPO_ROOT

LAYERS = ["generator", "spark", "load", "seed", "dbt_model"]
REPORTS_DIR = Path(os.environ.get("ADLEDGER_TRIAGE_REPORTS", REPO_ROOT / "triage" / "reports"))
MAX_SQL_CHARS = 2500
SAMPLE_ROWS = 20
ROWS_IN_PROMPT = 8

PIPELINE_CONTEXT = """\
You are the on-call data engineer for AdLedger, a batch pipeline on BigQuery. Layers, in order:
- generator: a Python job writes daily Google Ads cost CSVs (landing/ads_cost/v1|v2/dt=YYYY-MM-DD/) with
  columns date, hour, account_id, campaign_id, ad_group_id, keyword_id, device, impressions, clicks,
  cost (v1) or cost_micros (v2), currency / customer_currency_code, conversions, ingested_at. It also writes
  the FX table dbt/seeds/fx_rates.csv (USD = 1.0, INR about 0.012).
- spark: a PySpark job reprocesses the window ds-3..ds: reads CSVs with explicit schemas (a header that does not
  match fails the job), quarantines bad rows (bad_date, null_campaign, bad_hour, negative_clicks,
  clicks_gt_impressions, missing_fx_rate), deduplicates by the natural key keeping the latest ingested_at,
  converts to USD with the FX file, writes one Parquet file per date, and writes metrics (row counts per stage).
- load: a loader replaces one BigQuery partition per date in raw.ads_cost with a load job (WRITE_TRUNCATE on
  table$YYYYMMDD) and records Spark's written count in raw.ads_cost_load_metrics.
- seed: dbt seeds campaign_map.csv (campaign_name, campaign_id, channel, is_paid) and fx_rates.csv.
- dbt_model: dbt SQL models: stg_ga4__events, stg_ads__cost -> int_sessions, int_purchases, attribution models
  -> dim_user (SCD2), dim_campaign, fct_sessions, fct_orders, fct_campaign_daily. GA4 events come from a
  public dataset copy (raw.ga4_events) and are assumed correct.
Tests include uniqueness of the ads grain, reconciliation of spend (mart vs raw) and revenue (attribution vs
purchases), raw row counts vs Spark written counts, an FX plausibility check, a quarantine-rate check, SCD2 checks.
Several tests often fail from one root cause: find the single most upstream cause that explains them all."""

ANSWER_SPEC = """\
Answer with JSON only, no prose around it:
{"root_cause": "<one or two sentences naming the specific defect>",
 "layer": "<one of: generator, spark, load, seed, dbt_model>",
 "suggested_fix": "<concrete next step>",
 "confidence": <number between 0 and 1>,
 "evidence": ["<short fact from the input that supports this>", "..."]}"""


@dataclass
class Failure:
    kind: str                     # "test" or "task"
    name: str
    status: str
    message: str | None = None
    failures: int | None = None
    attached_node: str | None = None
    compiled_sql: str | None = None
    sample_rows: list[dict] = field(default_factory=list)
    upstream: list[str] = field(default_factory=list)
    log_tail: str | None = None


# ---------------------------------------------------------------- context gathering

def _short(uid: str) -> str:
    parts = uid.split(".")
    if parts[0] == "source":
        return f"source:{parts[-2]}.{parts[-1]}"
    return f"{parts[0]}:{parts[-1]}" if parts[0] in ("seed", "model") else parts[-1]


def lineage(manifest: dict, unique_id: str) -> list[str]:
    parent_map = manifest.get("parent_map", {})
    seen, stack = [], list(parent_map.get(unique_id, []))
    while stack:
        uid = stack.pop()
        if uid in seen:
            continue
        seen.append(uid)
        stack.extend(parent_map.get(uid, []))
    return [_short(u) for u in seen]


def _compiled_sql(result: dict, node: dict, target_dir: Path) -> str | None:
    if result.get("compiled_code"):
        return result["compiled_code"]
    path = node.get("compiled_path")
    for candidate in ([DBT_DIR / path, target_dir.parent / path] if path else []):
        if candidate.exists():
            return candidate.read_text()
    return None


def sample_failing_rows(bq, sql: str, limit: int = SAMPLE_ROWS) -> list[dict]:
    from google.cloud import bigquery
    cfg = bigquery.QueryJobConfig(maximum_bytes_billed=20 * 1024**3)
    rows = bq.query(f"select * from (\n{sql}\n) limit {limit}", job_config=cfg).result()
    return [{k: (v if isinstance(v, (int, float, bool, type(None))) else str(v)) for k, v in dict(r).items()}
            for r in rows]


def collect_test_failures(target_dir: Path, bq=None) -> list[Failure]:
    run_results = json.loads((target_dir / "run_results.json").read_text())
    manifest_path = target_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else {}
    nodes = manifest.get("nodes", {})
    failures = []
    for r in run_results["results"]:
        uid = r["unique_id"]
        if r["status"] not in ("fail", "warn", "error"):
            continue
        node = nodes.get(uid, {})
        f = Failure(kind="test" if uid.startswith("test.") else node.get("resource_type", "node"),
                    name=node.get("name") or uid.split(".")[-1], status=r["status"],
                    message=r.get("message"), failures=r.get("failures"),
                    attached_node=node.get("attached_node"), upstream=lineage(manifest, uid))
        f.compiled_sql = _compiled_sql(r, node, target_dir)
        if bq is not None and f.kind == "test" and f.compiled_sql and r["status"] in ("fail", "warn"):
            try:
                f.sample_rows = sample_failing_rows(bq, f.compiled_sql)
            except Exception as exc:  # sampling is best effort; the failure itself still goes in
                f.sample_rows = [{"sampling_error": str(exc)[:300]}]
        failures.append(f)
    return failures


def recent_spark_metrics(n: int = 2, metrics_dir: Path = METRICS_DIR) -> list[dict]:
    files = sorted(metrics_dir.glob("ds=*/counts.json"))[-n:]
    out = []
    for path in files:
        m = json.loads(path.read_text())
        m["landing_files"] = [Path(p).parent.parent.name + "/" + Path(p).parent.name for p in m.get("landing_files", [])]
        out.append(m)
    return out


# ---------------------------------------------------------------- prompt

def build_prompt(failures: list[Failure], metrics: list[dict]) -> str:
    parts = ["## Failures"]
    for f in failures:
        parts.append(f"### {f.kind} `{f.name}`: {f.status}")
        if f.message:
            parts.append(f"message: {f.message}")
        if f.failures is not None:
            parts.append(f"failing rows: {f.failures}")
        if f.attached_node:
            parts.append(f"tested node: {_short(f.attached_node)}")
        if f.upstream:
            parts.append("upstream: " + ", ".join(f.upstream))
        if f.compiled_sql:
            parts.append("sql:\n```sql\n" + f.compiled_sql[:MAX_SQL_CHARS] + "\n```")
        if f.sample_rows:
            parts.append("sample failing rows:\n" + "\n".join(json.dumps(r, default=str)
                                                             for r in f.sample_rows[:ROWS_IN_PROMPT]))
        if f.log_tail:
            parts.append("log tail:\n```\n" + f.log_tail + "\n```")
    if metrics:
        parts.append("## Recent Spark metrics (counts.json)")
        parts.extend("```json\n" + json.dumps(m, indent=1) + "\n```" for m in metrics)
    parts.append(ANSWER_SPEC)
    return "\n\n".join(parts)


# ---------------------------------------------------------------- backends

class QuotaExhausted(RuntimeError):
    """A daily request quota is used up; retrying today is pointless."""


def _post_json(url: str, payload: dict, headers: dict | None = None, timeout: int = 120,
               attempts: int = 4) -> dict:
    req = urllib.request.Request(url, data=json.dumps(payload).encode(),
                                 headers={"Content-Type": "application/json", **(headers or {})})
    for attempt in range(attempts):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read())
        except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError) as exc:
            # free tiers rate-limit (429), get overloaded (503) or time out: back off and retry
            retryable = not isinstance(exc, urllib.error.HTTPError) or exc.code in (429, 500, 503)
            if retryable and isinstance(exc, urllib.error.HTTPError) and exc.code == 429:
                # a daily quota will not reset within the backoff; fail fast so the next model is tried
                body = exc.read().decode(errors="replace")
                if "PerDay" in body:
                    raise QuotaExhausted(f"daily quota exhausted: {url.split('/models/')[-1]}") from exc
            if not retryable or attempt == attempts - 1:
                raise
            time.sleep(min(60, 5 * 2 ** attempt))
    raise RuntimeError("unreachable")


def _parse_answer(text: str) -> dict:
    text = text.strip()
    if text.startswith("```"):
        text = text.strip("`").removeprefix("json").strip()
    start, end = text.find("{"), text.rfind("}")
    answer = json.loads(text[start:end + 1])
    if answer.get("layer") not in LAYERS:
        answer["layer"] = "unknown"
    try:
        answer["confidence"] = float(answer.get("confidence", 0))
    except (TypeError, ValueError):
        answer["confidence"] = 0.0
    return answer


def diagnose_gemini(prompt: str, model: str) -> dict:
    key = os.environ.get("GEMINI_API_KEY")
    if not key:
        raise SystemExit("GEMINI_API_KEY is not set (get a free key at https://aistudio.google.com/apikey)")
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
    body = {
        "systemInstruction": {"parts": [{"text": PIPELINE_CONTEXT}]},
        "contents": [{"role": "user", "parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": 0.1, "responseMimeType": "application/json"},
    }
    resp = _post_json(url, body, headers={"x-goog-api-key": key})
    return _parse_answer(resp["candidates"][0]["content"]["parts"][0]["text"])


def diagnose_ollama(prompt: str, model: str) -> dict:
    host = os.environ.get("OLLAMA_HOST", "http://localhost:11434")
    body = {"model": model, "stream": False, "format": "json", "options": {"temperature": 0.1},
            "messages": [{"role": "system", "content": PIPELINE_CONTEXT}, {"role": "user", "content": prompt}]}
    resp = _post_json(f"{host}/api/chat", body, timeout=600)
    return _parse_answer(resp["message"]["content"])


def diagnose_heuristic(failures: list[Failure], metrics: list[dict]) -> dict:
    """Baseline: map failing test names straight to a layer, no reasoning over evidence."""
    names = " ".join(f.name for f in failures)
    logs = " ".join((f.log_tail or "") + " " + (f.message or "") for f in failures if f.kind == "task").lower()

    def answer(layer, cause, fix, conf):
        return {"root_cause": cause, "layer": layer, "suggested_fix": fix, "confidence": conf,
                "evidence": [f"{f.kind} {f.name} {f.status}" for f in failures][:6]}

    if any(f.kind == "task" for f in failures):
        if "header" in logs or "schema" in logs or "column" in logs:
            return answer("generator", "Landing file header does not match the expected schema (renamed column).",
                          "Check the upstream export for a renamed column; add a v3 schema branch if intended.", 0.6)
        return answer("spark", "A pipeline task failed; see the log tail.", "Read the task log.", 0.3)
    if "usd_rate" in names or "fx" in names:
        return answer("seed", "FX rates are out of the plausible range.", "Fix fx_rates and rerun Spark.", 0.6)
    if "campaign_name" in names or ("relationships" in names and "campaign" in names):
        return answer("seed", "A campaign is missing from the campaign_map seed.", "Add it to campaign_map.csv.", 0.6)
    if "raw_row_counts_match_spark_metrics" in names:
        return answer("load", "BigQuery row counts differ from Spark written counts (double or missing load).",
                      "Reload the affected partitions with WRITE_TRUNCATE.", 0.5)
    if "stg_ads__cost_grain_is_unique" in names:
        return answer("spark", "Duplicate ads rows reached BigQuery: dedupe did not run.",
                      "Check the Spark dedupe window.", 0.5)
    if "quarantine_rate" in names:
        return answer("generator", "Unusually many rows were quarantined: bad landing data.",
                      "Inspect the quarantine reasons for the landing day.", 0.4)
    if "dim_user" in names:
        return answer("dbt_model", "dim_user SCD2 versions are inconsistent.", "Check dim_user.sql.", 0.5)
    if "reconcile" in names:
        return answer("dbt_model", "A model between raw and the marts changes totals.", "Diff the model SQL.", 0.4)
    return answer("dbt_model", "Unknown; tests failed.", "Investigate the failing tests.", 0.1)


def diagnose(failures: list[Failure], metrics: list[dict], backend: str, model: str | None) -> dict:
    if backend == "heuristic":
        return diagnose_heuristic(failures, metrics)
    prompt = build_prompt(failures, metrics)
    if backend == "gemini":
        # free-tier models are often overloaded: try the requested one, then fall back
        models = [model] if model else os.environ.get(
            "ADLEDGER_TRIAGE_MODELS", "gemini-3.5-flash,gemini-3.7-flash,gemini-3.8-flash").split(",")
        for i, name in enumerate(models):
            try:
                answer = diagnose_gemini(prompt, name.strip())
                answer["model"] = name.strip()
                return answer
            except (urllib.error.URLError, TimeoutError, QuotaExhausted):
                if i == len(models) - 1:
                    raise
    if backend == "ollama":
        return diagnose_ollama(prompt, model or os.environ.get("ADLEDGER_TRIAGE_MODEL", "llama3.1:8b"))
    raise ValueError(f"unknown backend {backend}")


# ---------------------------------------------------------------- output

def write_report(diagnosis: dict, failures: list[Failure], backend: str, out_dir: Path = REPORTS_DIR) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    md = out_dir / f"{stamp}_triage.md"
    lines = [
        f"# Triage: {diagnosis.get('layer', 'unknown')} - {diagnosis.get('root_cause', '')[:80]}",
        "",
        f"*{stamp}, backend `{backend}`, confidence {diagnosis.get('confidence', 0):.2f}*",
        "",
        "## Likely root cause", "", diagnosis.get("root_cause", ""), "",
        f"**Layer:** `{diagnosis.get('layer')}`", "",
        "## Suggested fix", "", diagnosis.get("suggested_fix", ""), "",
        "## Evidence", "", *[f"- {e}" for e in diagnosis.get("evidence", [])], "",
        "## Failures", "",
        *[f"- {f.kind} `{f.name}`: **{f.status}**" + (f" ({f.failures} rows)" if f.failures else "")
          for f in failures],
        "", "_Drafted automatically by triage/triage_agent.py. Verify before acting._", "",
    ]
    md.write_text("\n".join(lines))
    md.with_suffix(".json").write_text(json.dumps(
        {"diagnosis": diagnosis, "backend": backend, "failures": [asdict(f) for f in failures]},
        indent=2, default=str))
    return md


def open_issue(report: Path, diagnosis: dict) -> None:
    title = f"[triage] {diagnosis.get('layer')}: {diagnosis.get('root_cause', '')[:70]}"
    subprocess.run(["gh", "issue", "create", "--title", title, "--body-file", str(report)], check=True)


def triage(target_dir: Path = DBT_DIR / "target", backend: str = "heuristic", model: str | None = None,
           sample: bool = True, task_failure: str | None = None, log_text: str | None = None,
           out_dir: Path = REPORTS_DIR) -> tuple[dict | None, Path | None]:
    failures: list[Failure] = []
    if task_failure:
        failures.append(Failure(kind="task", name=task_failure, status="error",
                                log_tail=(log_text or "")[-4000:]))
    elif (target_dir / "run_results.json").exists():
        bq = None
        if sample and backend != "heuristic":
            from common.bq import client
            bq = client()
        failures = collect_test_failures(target_dir, bq)
    if not failures:
        print("nothing to triage: no failed or warned tests")
        return None, None
    diagnosis = diagnose(failures, recent_spark_metrics(), backend, model)
    report = write_report(diagnosis, failures, backend, out_dir)
    print(f"{diagnosis['layer']}: {diagnosis['root_cause']} (confidence {diagnosis['confidence']:.2f})")
    print(f"report: {report}")
    return diagnosis, report


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--target-dir", type=Path, default=DBT_DIR / "target")
    p.add_argument("--backend", choices=["gemini", "ollama", "heuristic"],
                   default=os.environ.get("ADLEDGER_TRIAGE_BACKEND", "gemini"))
    p.add_argument("--model")
    p.add_argument("--no-sample", action="store_true", help="do not query BigQuery for failing rows")
    p.add_argument("--task-failure", help="name of a failed pipeline task (instead of dbt results)")
    p.add_argument("--log-file", type=Path, help="log of the failed task")
    p.add_argument("--error-text", help="error message of the failed task")
    p.add_argument("--open-issue", action="store_true", help="open a GitHub issue with gh")
    args = p.parse_args()
    log_text = args.error_text or ""
    if args.log_file and args.log_file.exists():
        log_text += "\n" + args.log_file.read_text(errors="replace")
    diagnosis, report = triage(args.target_dir, args.backend, args.model, not args.no_sample,
                               args.task_failure, log_text)
    if diagnosis and args.open_issue:
        open_issue(report, diagnosis)


if __name__ == "__main__":
    main()
