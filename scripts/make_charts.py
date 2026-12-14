"""Draw the README charts from measured results: docs/img/results.png and docs/img/triage_eval.png.

Reads local Spark output (data/warehouse, data/quarantine), docs/results/spark_tuning.md, docs/results/bytes_scanned.md and
docs/results/triage_eval_heuristic.json, so run it after `make spark-bench bytes triage-eval`.

    python -m scripts.make_charts
"""
from __future__ import annotations

import json
import re

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

import pyarrow.parquet as pq  # noqa: E402

from common.config import QUARANTINE_DIR, REPO_ROOT, WAREHOUSE_DIR  # noqa: E402
from scripts.collect_numbers import landing_rows, parquet_rows, quarantine_by_reason  # noqa: E402

RESULTS, IMG = REPO_ROOT / "docs" / "results", REPO_ROOT / "docs" / "img"
BLUE, GREEN, ORANGE, RED, GREY = "#2f6fb0", "#3a9d5d", "#e08a2c", "#c8453d", "#8a94a0"
plt.rcParams.update({"font.size": 10, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.titleweight": "bold", "axes.titlesize": 11})


def md_rows(name: str) -> list[list[str]]:
    """Cells of every data row in a markdown table."""
    rows = []
    for line in (RESULTS / name).read_text().splitlines():
        if line.startswith("|") and not set(line.strip()) <= set("|-: "):
            rows.append([c.strip() for c in line.strip().strip("|").split("|")])
    return rows[1:]  # drop the header row


def funnel(ax) -> None:
    generated, written = landing_rows(), parquet_rows(WAREHOUSE_DIR)
    quarantined = sum(quarantine_by_reason().values())
    labels = ["Clean rows loaded\nto BigQuery", "Quarantined (bad rows)", "Removed by dedupe /\nrestatements",
              "Generated (landing CSVs)"]
    vals = [written, quarantined, generated - quarantined - written, generated]
    bars = ax.barh(labels, [v / 1e6 for v in vals], color=[GREEN, ORANGE, RED, BLUE])
    for bar, v in zip(bars, vals):
        ax.text(bar.get_width() + generated / 1e6 * 0.01, bar.get_y() + bar.get_height() / 2, f"{v:,}",
                va="center", fontsize=9)
    ax.set_xlabel("rows (millions)")
    ax.set_xlim(0, generated / 1e6 * 1.22)
    ax.set_title(f"Spark ETL: where {generated / 1e6:.1f}M ad-cost rows go")


def bytes_scanned(ax) -> None:
    sizes = {}
    for cells in md_rows("bytes_scanned.md"):
        m = re.match(r"([\d.]+) (KB|MB|GB)", cells[1])
        if m:
            sizes["Flat table" if "unpartitioned" in cells[0] else "Partitioned +\nclustered"] = \
                float(m[1]) * {"KB": 1e-3, "MB": 1, "GB": 1e3}[m[2]]
    flat, part = sizes["Flat table"], sizes["Partitioned +\nclustered"]
    bars = ax.bar(list(sizes), list(sizes.values()), color=[GREY, BLUE], width=0.55)
    for bar in bars:
        ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + flat * 0.02, f"{bar.get_height():.1f} MB",
                ha="center")
    ax.set_ylabel("bytes scanned (MB)")
    ax.set_ylim(0, flat * 1.15)
    ax.set_title(f"Same 7-day query: {1 - part / flat:.0%} fewer bytes scanned")


def quarantine_per_day(ax) -> None:
    """Quarantined rows per landing day, from the final quarantine output (one partition per landing day)."""
    days, reasons = [], {}
    for part in sorted(QUARANTINE_DIR.glob("landing_dt=*")):
        days.append(part.name.split("=")[1][5:])
        counts: dict[str, int] = {}
        for f in part.glob("*.parquet"):
            for r in pq.read_table(f, columns=["dq_reason"]).column("dq_reason").to_pylist():
                counts[r] = counts.get(r, 0) + 1
        for k in set(reasons) | set(counts):
            reasons.setdefault(k, [0] * (len(days) - 1)).append(counts.get(k, 0))
    bottom = [0] * len(days)
    for (k, v), color in zip(sorted(reasons.items()), [ORANGE, RED, BLUE, GREEN]):
        ax.bar(days, v, bottom=bottom, label=k, color=color, width=0.85)
        bottom = [x + y for x, y in zip(bottom, v)]
    ax.set_xticks(range(0, len(days), 7))
    ax.set_xticklabels(days[::7])
    ax.set_ylabel("rows quarantined")
    ax.set_ylim(0, max(bottom) * 1.35)
    ax.legend(fontsize=8, frameon=False, ncol=2, loc="upper left")
    ax.set_title("Data health: quarantined rows per landing day, by reason")


def spark_tuning(ax) -> None:
    rows = [c for c in md_rows("spark_tuning.md") if c[0].isdigit()]
    parts, med = [c[0] for c in rows], [float(c[1]) for c in rows]
    ax.plot(parts, med, marker="o", color=BLUE, lw=2)
    for p, m in zip(parts, med):
        ax.annotate(f"{m} s", (p, m), textcoords="offset points", xytext=(0, 8), ha="center")
    ax.set_ylim(min(med) - 1, max(med) + 1)
    ax.set_xlabel("spark.sql.shuffle.partitions")
    ax.set_ylabel("median runtime (s)")
    ax.set_title(f"Spark tuning: {parts[med.index(min(med))]} shuffle partitions is fastest")


def triage_eval() -> None:
    ev = json.loads((RESULTS / "triage_eval_heuristic.json").read_text())
    keys = [("detected", "caught by tests"), ("layer_correct", "layer right"), ("cause_correct", "root cause right")]
    fig, ax = plt.subplots(figsize=(9, 3.6), dpi=110)
    for i, r in enumerate(ev[::-1]):
        for j, (key, _) in enumerate(keys):
            ax.scatter(j, i, s=260, color=GREEN if r[key] else RED, marker="s")
            ax.text(j, i, "✓" if r[key] else "✗", ha="center", va="center", color="white", fontsize=9,
                    fontweight="bold")
    ax.set_yticks(range(len(ev)))
    ax.set_yticklabels([r["fault"] for r in ev[::-1]], fontsize=9)
    ax.set_xticks(range(len(keys)))
    ax.set_xticklabels([f"{label}\n{sum(bool(r[k]) for r in ev)}/{len(ev)}" for k, label in keys])
    ax.xaxis.tick_top()
    ax.set_xlim(-0.6, 2.6)
    for spine in ax.spines.values():
        spine.set_visible(False)
    ax.tick_params(length=0)
    ax.set_title(f"Fault injection: {len(ev)} broken pipelines, rule-based triage baseline", pad=34)
    fig.tight_layout()
    fig.savefig(IMG / "triage_eval.png", facecolor="white")


def main() -> None:
    fig, ax = plt.subplots(2, 2, figsize=(12, 7.2), dpi=110)
    funnel(ax[0, 0])
    bytes_scanned(ax[0, 1])
    quarantine_per_day(ax[1, 0])
    spark_tuning(ax[1, 1])
    fig.tight_layout(h_pad=2.5, w_pad=3)
    fig.savefig(IMG / "results.png", facecolor="white")
    triage_eval()
    print(f"wrote {IMG / 'results.png'} and {IMG / 'triage_eval.png'}")


if __name__ == "__main__":
    main()
