"""Summarize analysis-track JSONL result rows into Markdown tables.

    python -m graphbench.analysis.summarize results/_raw/*analysis*.jsonl
"""
from __future__ import annotations

import glob
import statistics
import sys
from collections import defaultdict
from pathlib import Path

from .. import results
from . import spec as analysis_spec

DATASET_ORDER = ["poc", "s100k", "s400k", "s1m", "s1500k", "s2m", "s3m", "s4m", "s5m", "s7m", "s10m", "s15m"]


def _label(row: dict) -> str:
    e = row["engine"]
    comp = row.get("compute") or {}
    if comp.get("location") == "databricks_app":
        return f"{e} ({comp.get('app_compute_size')})"
    return e


def _med(xs: list[float | None]) -> float | None:
    vals = [x for x in xs if x is not None]
    return round(statistics.median(vals), 2) if vals else None


def fmt_ms(v: float | None) -> str:
    if v is None:
        return "–"
    if v < 10:
        return f"{v:.1f} ms"
    if v < 10_000:
        return f"{v:,.0f} ms"
    return f"{v / 1000:,.1f} s"


def summarize(rows: list[dict]) -> dict:
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for r in rows:
        key_id = r["query_id"] or ("_reload" if r["phase"] == "reload" else "_setup")
        groups[(_label(r), r["dataset"], key_id)].append(r)

    out = {}
    for key, rs in groups.items():
        latest = max(r["run_id"] for r in rs)
        rs = [r for r in rs if r["run_id"] == latest]
        ok = [r for r in rs if r["status"] == "ok"]
        rec = {
            "engine": rs[0]["engine"],
            "label": key[0],
            "dataset": key[1],
            "algorithm_id": key[2],
            "scale": rs[0].get("scale"),
            "run_id": latest,
        }
        if key[2] in ("_setup", "_reload"):
            r = rs[0]
            rec.update(status=r["status"], error=r.get("error"), e2e_ms=r.get("e2e_ms"),
                       load_ms=r.get("engine_ms"), peak_rss_mb=r.get("peak_rss_mb"), metrics=r.get("metrics"))
        elif ok:
            cold = [r for r in ok if r["run_kind"] == "cold"]
            warm = [r for r in ok if r["run_kind"] == "warm"]
            flags = {r.get("correctness_flag") for r in ok}
            flag = ("silent_wrong_answer" if "silent_wrong_answer" in flags
                    else "correct" if flags == {"correct"} else "unverified")
            rec.update(
                status="ok",
                correctness_flag=flag,
                cold_e2e_ms=cold[0]["e2e_ms"] if cold else None,
                warm_e2e_ms=_med([r["e2e_ms"] for r in warm]),
                cold_engine_ms=cold[0]["engine_ms"] if cold else None,
                warm_engine_ms=_med([r["engine_ms"] for r in warm]),
                peak_rss_mb=max((r.get("peak_rss_mb") or 0.0) for r in ok) or None,
                summary=((ok[-1].get("metrics") or {}).get("summary")),
            )
        else:
            r = rs[0]
            rec.update(status=r["status"], error=r.get("error"), peak_rss_mb=r.get("peak_rss_mb"))
        out[key] = rec
    return out


def cell(rec: dict | None) -> str:
    if rec is None:
        return "not run"
    if rec["status"] == "skipped":
        err = rec.get("error") or ""
        return "not run: OOM" if "out of memory" in err.lower() else "skipped"
    if rec["status"] != "ok":
        return {"oom": "OOM", "timeout": "timeout", "error": "error"}.get(rec["status"], rec["status"])
    ms = rec.get("warm_e2e_ms") if rec.get("warm_e2e_ms") is not None else rec.get("cold_e2e_ms")
    s = fmt_ms(ms)
    if rec.get("correctness_flag") == "silent_wrong_answer":
        s += " **wrong**"
    elif rec.get("correctness_flag") == "unverified":
        s += " (unverified)"
    return s


def markdown_table(summary: dict, dataset_name: str, labels: list[str]) -> str:
    aids = analysis_spec.algorithm_ids()
    head = "| Algorithm | " + " | ".join(labels) + " |\n|---|" + "---|" * len(labels) + "\n"
    lines = []
    for aid in aids:
        row_cells = []
        for lb in labels:
            rec = summary.get((lb, dataset_name, aid))
            setup = summary.get((lb, dataset_name, "_setup"))
            if rec is None and setup and setup["status"] != "ok":
                rec = setup
            row_cells.append(cell(rec))
        lines.append(f"| `{aid}` | " + " | ".join(row_cells) + " |")
    return head + "\n".join(lines)


def main(argv=None) -> None:
    argv = argv if argv is not None else sys.argv[1:]
    rows = []
    for pat in argv:
        for f in sorted(glob.glob(pat)):
            rows.extend(results.read(Path(f)))
    if not rows:
        print("No analysis rows found.")
        return
    summary = summarize(rows)
    labels = sorted({k[0] for k in summary})
    for ds in DATASET_ORDER:
        present = [lb for lb in labels if any(k[0] == lb and k[1] == ds for k in summary)]
        if present:
            print(f"\n### {ds}\n")
            print(markdown_table(summary, ds, present))


if __name__ == "__main__":
    main()
