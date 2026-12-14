"""Aggregate results rows into one record per (engine, client location, dataset, query).

Used by make_charts.py and scripts/summarize.py, and meant as the reference reader for the future showcase
app: it shows how to go from raw rows to "cold time, warm median, status, correctness".

    python -m graphbench.summarize results/runs/*.jsonl
"""
from __future__ import annotations

import glob
import statistics
import sys
from collections import defaultdict
from pathlib import Path

from . import results, spec

ROOT = Path(__file__).resolve().parent.parent
DATASET_ORDER = ["poc", "s100k", "s400k", "s1m", "s2m"]
ENGINE_ORDER = ["relate_databricks_app", "networkx_databricks_app", "gsql2rsql_warehouse", "prograph_warehouse",
                "relate_local", "networkx_local"]


def load_all(pattern: str | None = None) -> list[dict]:
    files = sorted(glob.glob(pattern or str(ROOT / "results" / "runs" / "*.jsonl")))
    rows = []
    for f in files:
        rows.extend(results.read(Path(f)))
    return rows


def label(row: dict) -> str:
    e = row["engine"]
    if (row.get("compute") or {}).get("location") == "sql_warehouse":
        where = (row.get("client") or {}).get("location", "?")
        return f"{e} (from {'app' if where == 'databricks_app' else where})"
    return e


def _med(xs):
    xs = [x for x in xs if x is not None]
    return round(statistics.median(xs), 2) if xs else None


def summarize(rows: list[dict]) -> dict:
    """{(label, dataset, query_id or '_setup'): record}. The latest run_id wins per key."""
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for r in rows:
        groups[(label(r), r["dataset"], r["query_id"] or "_setup")].append(r)
    out = {}
    for key, rs in groups.items():
        latest = max(r["run_id"] for r in rs)
        rs = [r for r in rs if r["run_id"] == latest]
        ok = [r for r in rs if r["status"] == "ok"]
        rec = {"engine": rs[0]["engine"], "label": key[0], "dataset": key[1], "query_id": key[2],
               "engine_version": rs[0]["engine_version"], "scale": rs[0]["scale"], "compute": rs[0]["compute"],
               "client": rs[0]["client"], "run_id": latest}
        if key[2] == "_setup":
            r = rs[0]
            rec.update(status=r["status"], error=r["error"], load_ms=r["engine_ms"], setup_ms=r["e2e_ms"],
                       peak_rss_mb=r["peak_rss_mb"], metrics=r["metrics"])
        elif ok:
            cold = [r for r in ok if r["run_kind"] == "cold"]
            warm = [r for r in ok if r["run_kind"] == "warm"]
            flags = {r["correctness_flag"] for r in ok}
            flag = ("silent_wrong_answer" if "silent_wrong_answer" in flags
                    else "correct" if flags == {"correct"} else "unverified")
            failed_later = [r for r in rs if r["status"] != "ok"]
            rec.update(status="ok", correctness_flag=flag, rows=ok[-1]["rows"],
                       expected_rows=(ok[-1].get("correctness_detail") or {}).get("expected_rows"),
                       cold_e2e_ms=cold[0]["e2e_ms"] if cold else None,
                       cold_engine_ms=cold[0]["engine_ms"] if cold else None,
                       warm_e2e_ms=_med([r["e2e_ms"] for r in warm]),
                       warm_engine_ms=_med([r["engine_ms"] for r in warm]),
                       warm_runs=len(warm), peak_rss_mb=max((r["peak_rss_mb"] or 0) for r in ok) or None,
                       known_issue=ok[0].get("known_issue"),
                       later_failure=failed_later[0]["status"] if failed_later else None,
                       sql_chars=(ok[0].get("metrics") or {}).get("sql_chars"))
        else:
            r = rs[0]
            rec.update(status=r["status"], error=r["error"], correctness_flag=None, known_issue=r.get("known_issue"),
                       peak_rss_mb=r.get("peak_rss_mb"), cold_e2e_ms=r.get("e2e_ms"))
        out[key] = rec
    return out


def fmt_ms(v) -> str:
    if v is None:
        return "–"
    if v < 10:
        return f"{v:.1f}"
    if v < 10_000:
        return f"{v:,.0f}"
    return f"{v / 1000:,.1f} s"


def cell(rec: dict | None) -> str:
    if rec is None:
        return "not run"
    if rec["status"] != "ok":
        return {"translate_error": "translate error", "unsupported": "unsupported", "timeout": "timeout",
                "oom": "OOM", "error": "error"}.get(rec["status"], rec["status"])
    s = fmt_ms(rec["warm_e2e_ms"] if rec["warm_e2e_ms"] is not None else rec["cold_e2e_ms"])
    if rec["correctness_flag"] == "silent_wrong_answer":
        s += f" **wrong ({rec['rows']} of {rec['expected_rows']} rows)**"
    elif rec["correctness_flag"] == "unverified":
        s += " (unverified)"
    return s


def markdown_table(summary: dict, dataset: str, labels: list[str]) -> str:
    qids = spec.query_ids()
    head = "| Query | " + " | ".join(labels) + " |\n|---|" + "---|" * len(labels) + "\n"
    lines = []
    for q in qids:
        cells = []
        for lb in labels:
            rec = summary.get((lb, dataset, q))
            setup = summary.get((lb, dataset, "_setup"))
            if rec is None and setup and setup["status"] != "ok":
                rec = setup
            cells.append(cell(rec))
        lines.append(f"| `{q}` | " + " | ".join(cells) + " |")
    return head + "\n".join(lines)


def setup_table(summary: dict, labels: list[str]) -> str:
    """Load time and peak memory per (engine, dataset) for in-process engines."""
    head = "| Engine | Dataset | Status | Download (ms) | Open / load (ms) | Peak RSS (MB) | Memory limit (MB) |\n" \
           "|---|---|---|---|---|---|---|\n"
    lines = []
    for lb in labels:
        for d in DATASET_ORDER:
            rec = summary.get((lb, d, "_setup"))
            if not rec or rec["compute"].get("location") == "sql_warehouse":
                continue
            peak = max([rec.get("peak_rss_mb") or 0] + [summary[k].get("peak_rss_mb") or 0 for k in summary
                                                        if k[0] == lb and k[1] == d and k[2] != "_setup"]) or None
            m = rec.get("metrics") or {}
            limit = rec["compute"].get("memory_limit_mb")
            lines.append(f"| {lb} | {d} | {rec['status']} | {fmt_ms(m.get('download_ms') or None)} | "
                         f"{fmt_ms(m.get('load_ms'))} | {f'{peak:,.0f}' if peak else '–'} | "
                         f"{f'{limit:,.0f}' if limit else '–'} |")
    return head + "\n".join(lines)


def main(argv=None):
    argv = argv if argv is not None else sys.argv[1:]
    rows = []
    for f in argv or [str(ROOT / "results" / "runs" / "*.jsonl")]:
        rows.extend(load_all(f))
    summary = summarize(rows)
    labels = sorted({k[0] for k in summary}, key=lambda s: (ENGINE_ORDER.index(s.split()[0])
                                                           if s.split()[0] in ENGINE_ORDER else 99, s))
    for d in DATASET_ORDER:
        present = [lb for lb in labels if any(k[0] == lb and k[1] == d for k in summary)]
        if present:
            print(f"\n### {d}\n")
            print(markdown_table(summary, d, present))
    print("\n### Setup and memory (in-process engines)\n")
    print(setup_table(summary, labels))


if __name__ == "__main__":
    main()
