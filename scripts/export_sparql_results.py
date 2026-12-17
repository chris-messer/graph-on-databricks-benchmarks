#!/usr/bin/env python
"""Export scrubbed, schema-validated SPARQL benchmark rows from Delta into results/runs/.

Reads <catalog>.<schema>.sparql_bench_results without modifying existing Cypher/analysis result files.

    python scripts/export_sparql_results.py --run-tag sparql_scale --out results/runs/sparql-scale.jsonl
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from graphbench import results, warehouse  # noqa: E402


def main() -> None:
    import jsonschema

    ap = argparse.ArgumentParser()
    ap.add_argument("--results-table", default="sparql_bench_results")
    ap.add_argument("--run-tag", default="sparql_scale")
    ap.add_argument("--out", default=str(ROOT / "results" / "runs" / "sparql-scale.jsonl"))
    a = ap.parse_args()

    validator = jsonschema.Draft202012Validator(json.loads(results.SCHEMA_PATH.read_text()))
    cat, sch = warehouse.catalog_schema()
    rows_raw = warehouse.execute(
        f"SELECT row_json FROM {cat}.{sch}.{a.results_table} WHERE run_tag = '{a.run_tag}' ORDER BY written_at"
    )
    parsed = [json.loads(rj) for (rj,) in rows_raw]

    # Backfill any missing server_times (e.g. if Query History metrics lagged past the job's end-of-task window)
    by_ds: dict[str, list[dict]] = {}
    for r in parsed:
        if (
            r.get("phase") == "query"
            and r.get("status") == "ok"
            and r.get("engine_ms") is None
            and (r.get("metrics") or {}).get("client_window")
        ):
            by_ds.setdefault(r.get("dataset") or "", []).append(r)
    for ds, missing in sorted(by_ds.items()):
        windows = [tuple(r["metrics"]["client_window"]) for r in missing]
        server = warehouse.server_times(windows, wait_s=120.0, client_app_substr="graphbench-ontop")
        matched = 0
        for r, st_srv in zip(missing, server):
            if st_srv:
                if st_srv.get("result_from_cache") is True:
                    raise SystemExit(f"Cached result detected on backfill: {ds}/{r.get('query_id')}")
                r["engine_ms"] = st_srv["total_time_ms"]
                r["metrics"] = {**(r.get("metrics") or {}), "server": st_srv}
                r["result_from_cache"] = False
                matched += 1
        print(f"export backfill {ds}: matched {matched}/{len(missing)}")

    out_rows = []
    for r in parsed:
        r.setdefault("track", "sparql")
        r.setdefault("query_language", "sparql")
        r.setdefault("reported_status", r.get("status"))
        r.setdefault("reported_reason", None)
        srv = (r.get("metrics") or {}).get("server") or {}
        if srv.get("result_from_cache") is True:
            raise SystemExit(f"Cached result detected in exported row: {r.get('dataset')}/{r.get('query_id')}")
        if r.get("phase") == "query" and r.get("status") == "ok" and r.get("engine_ms") is None:
            raise SystemExit(f"Missing engine_ms in exported row: {r.get('dataset')}/{r.get('query_id')} run {r.get('run_index')}")
        r["result_from_cache"] = False
        if "correctness_basis" not in r or r["correctness_basis"] is None:
            if r.get("phase") == "query" and r.get("status") == "ok":
                if r.get("correctness_flag") == "agrees_with_prograph":
                    r["correctness_basis"] = "prograph_cross_check"
                elif r.get("correct") is not None:
                    r["correctness_basis"] = "expected_sparql"
                else:
                    r["correctness_basis"] = "unverified"
        r = results.scrub(r)
        errs = list(validator.iter_errors(r))
        if errs:
            raise SystemExit(f"row fails schema: {errs[0].message}")
        out_rows.append(r)

    out_path = Path(a.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w") as fh:
        for r in out_rows:
            fh.write(json.dumps(r) + "\n")
    print(f"wrote {len(out_rows)} rows to {out_path}")


if __name__ == "__main__":
    main()
