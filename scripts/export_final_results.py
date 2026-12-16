#!/usr/bin/env python
"""Export the final benchmark rows from Delta into results/runs/ (scrubbed, schema-checked JSON Lines).

Sources, both written by Databricks jobs and apps, never by a laptop pipeline:
- <catalog>.<schema>.app_bench_results_final: the in-app runs (run_tag app_final) of Relate and NetworkX, query and
  analysis tracks, with reported_status and reported_reason (see docs/details.md, "Reported status").
- <catalog>.<schema>.warehouse_bench_results, run_tag scale: gsql2rsql and prograph on SQL warehouses.
- <catalog>.<schema>.analysis_results_nodeweave, run_tag overnight: nodeweave on serverless Spark, analysis track
  (written by a separate job whose code is not in this repo; only its result rows are exported).

Each output row is the stored result row (row_json) plus the table's current correctness fields, so later
cross-checks (correctness_basis spark_sql_crosscheck) are included. Workspace identifiers are removed by
graphbench.results.scrub.

    python scripts/export_final_results.py
"""
from __future__ import annotations

import json
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from graphbench import results, warehouse  # noqa: E402

OUT = ROOT / "results" / "runs"


_NODEWEAVE_BASIS = {"networkx_reference": "networkx_reference", "spark_sql": "spark_sql_crosscheck",
                    "spark_sql_zero_triangles": "spark_sql_crosscheck",
                    "spark_sql_bellman_iff": "spark_sql_crosscheck"}
# Behavior-level notes only: the stored rows name source lines of a private library.
_NODEWEAVE_ISSUES = {
    "100 hops": "shortestPaths treats nodes more than 100 hops away as unreachable, with no warning or parameter "
                "(no effect on this data: the longest shortest path from the fixed sources is 23 hops)",
    "self-loops": "localClusteringCoefficient does not drop self-loops before counting triangles (no effect on "
                  "this data: it has no self-loops)",
}


def _basis_for_warehouse(row: dict) -> str:
    if row.get("correctness_flag") in ("correct", "silent_wrong_answer"):
        # rows judged from a known issue, without a reference answer at this size: only q5, whose answer is
        # size-independent (MADE_AT never crosses clusters)
        return "size_invariant" if "note" in (row.get("correctness_detail") or {}) else "expected_answers"
    return "unverified" if row.get("status") == "ok" else None


def main() -> None:
    import jsonschema

    validator = jsonschema.Draft202012Validator(json.loads(results.SCHEMA_PATH.read_text()))
    cat, sch = warehouse.catalog_schema()
    files: dict[str, list[dict]] = defaultdict(list)

    app_rows = warehouse.execute(
        f"SELECT row_json, track, correct, correctness_flag, correctness_basis, reported_status, reported_reason "
        f"FROM {cat}.{sch}.app_bench_results_final ORDER BY written_at, row_uid")
    for rj, track, correct, flag, basis, rstatus, reason in app_rows:
        r = json.loads(rj)
        r.update(track=track, correct=correct, correctness_flag=flag, correctness_basis=basis,
                 reported_status=rstatus, reported_reason=reason)
        size = r["compute"]["app_compute_size"].lower()
        files[f"app-{track}-{size}"].append(r)

    wh_rows = warehouse.execute(
        f"SELECT row_json FROM {cat}.{sch}.warehouse_bench_results WHERE run_tag = 'scale' "
        f"ORDER BY written_at")
    for (rj,) in wh_rows:
        r = json.loads(rj)
        if isinstance(r.get("correctness_detail"), str):
            r["correctness_detail"] = {"note": r["correctness_detail"]}
        r.update(track="query", correctness_basis=_basis_for_warehouse(r), reported_status=r["status"],
                 reported_reason=None)
        files["warehouse-scale"].append(r)

    nw_rows = warehouse.execute(
        f"SELECT row_json FROM {cat}.{sch}.analysis_results_nodeweave WHERE run_tag = 'overnight' "
        f"ORDER BY nodes, written_at")
    for (rj,) in nw_rows:
        r = json.loads(rj)
        r.pop("run_tag", None)
        oracle = (r.get("correctness_detail") or {}).get("oracle")
        basis = None if r["phase"] == "setup" else _NODEWEAVE_BASIS.get(oracle, "unverified")
        issue = r.get("known_issue") or ""
        r.update(correctness_basis=basis, reported_status=r["status"], reported_reason=None,
                 known_issue=next((v for k, v in _NODEWEAVE_ISSUES.items() if k in issue), None))
        files["serverless-analysis-nodeweave"].append(r)

    OUT.mkdir(parents=True, exist_ok=True)
    for name, rows in sorted(files.items()):
        rows = [results.scrub(r) for r in rows]
        for i, r in enumerate(rows):
            errs = list(validator.iter_errors(r))
            if errs:
                raise SystemExit(f"{name} row {i} fails the schema: {errs[0].message}")
        with open(OUT / f"{name}.jsonl", "w") as fh:
            for r in rows:
                fh.write(json.dumps(r) + "\n")
        print(f"wrote {len(rows)} rows to {(OUT / f'{name}.jsonl').relative_to(ROOT)}")


if __name__ == "__main__":
    main()
