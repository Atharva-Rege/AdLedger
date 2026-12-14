import json
from pathlib import Path

import pytest

from loaders.publish_dq_results import test_rows as dq_test_rows
from triage import triage_agent
from triage.triage_agent import (Failure, _parse_answer, build_prompt, collect_test_failures, diagnose_heuristic,
                                 lineage)

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def target_dir(tmp_path):
    for name in ("run_results.json", "manifest.json"):
        (tmp_path / name).write_text((FIXTURES / name).read_text())
    return tmp_path


def test_dq_rows_one_per_test():
    rows = dq_test_rows(json.loads((FIXTURES / "run_results.json").read_text()),
                        json.loads((FIXTURES / "manifest.json").read_text()))
    assert [r["status"] for r in rows] == ["fail", "pass", "warn"]
    first = rows[0]
    assert first["run_id"] == "abc-123"
    assert first["test_name"] == "stg_ads__cost_grain_is_unique"
    assert first["attached_node"] == "model.adledger.stg_ads__cost"
    assert first["failures"] == 412


def test_collect_keeps_failed_and_warned_tests_with_lineage(target_dir):
    failures = collect_test_failures(target_dir, bq=None)
    assert [(f.name, f.status) for f in failures] == [("stg_ads__cost_grain_is_unique", "fail"),
                                                       ("assert_ads_cost_volume_within_3_sigma", "warn")]
    assert "having count(*) > 1" in failures[0].compiled_sql
    assert set(failures[0].upstream) == {"model:stg_ads__cost", "source:raw.ads_cost", "seed:campaign_map"}


def test_lineage_walks_all_ancestors():
    manifest = json.loads((FIXTURES / "manifest.json").read_text())
    assert lineage(manifest, "model.adledger.stg_ads__cost") == ["seed:campaign_map", "source:raw.ads_cost"]


def test_prompt_contains_evidence_and_answer_spec(target_dir):
    failures = collect_test_failures(target_dir)
    failures[0].sample_rows = [{"cost_date": "2026-10-12", "hour": 3, "n": 2}]
    prompt = build_prompt(failures, [{"ds": "2026-10-12", "read_rows": 10, "landing_files": []}])
    for expected in ["stg_ads__cost_grain_is_unique", "failing rows: 412", '"hour": 3', "read_rows",
                     '"layer"', "source:raw.ads_cost"]:
        assert expected in prompt


@pytest.mark.parametrize("text,layer", [
    ('{"root_cause": "x", "layer": "load", "suggested_fix": "y", "confidence": 0.8, "evidence": []}', "load"),
    ('```json\n{"root_cause": "x", "layer": "spark", "confidence": "0.5"}\n```', "spark"),
    ('Sure! {"root_cause": "x", "layer": "warehouse", "confidence": 1}', "unknown"),
])
def test_parse_answer_is_tolerant(text, layer):
    answer = _parse_answer(text)
    assert answer["layer"] == layer
    assert isinstance(answer["confidence"], float)


def test_heuristic_baseline_maps_tests_to_layers():
    def run(*names, kind="test", log=None):
        return diagnose_heuristic([Failure(kind=kind, name=n, status="fail", log_tail=log) for n in names], [])
    assert run("stg_ads__cost_grain_is_unique")["layer"] == "spark"
    assert run("stg_ads__cost_grain_is_unique", "assert_raw_row_counts_match_spark_metrics")["layer"] == "load"
    assert run("stg_ads__cost_usd_rate_is_plausible")["layer"] == "seed"
    assert run("not_null_stg_ads__cost_campaign_name")["layer"] == "seed"
    assert run("assert_dim_user_no_overlapping_versions")["layer"] == "dbt_model"
    assert run("spark", kind="task", log="CSV header does not conform to the schema")["layer"] == "generator"


def test_triage_writes_report(target_dir, tmp_path, monkeypatch):
    monkeypatch.setattr(triage_agent, "METRICS_DIR", tmp_path / "no_metrics")
    diagnosis, report = triage_agent.triage(target_dir, backend="heuristic", out_dir=tmp_path / "reports")
    assert diagnosis["layer"] == "spark"
    assert report.exists() and report.with_suffix(".json").exists()
    assert "stg_ads__cost_grain_is_unique" in report.read_text()
