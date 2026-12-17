#!/usr/bin/env python
"""Export scrubbed, schema-validated SPARQL benchmark rows from Delta into results/runs/sparql-smoke.jsonl.

Reads <catalog>.<schema>.sparql_bench_results without modifying existing Cypher/analysis result files.

    python scripts/export_sparql_results.py --run-tag sparql_smoke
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
    ap.add_argument("--run-tag", default="sparql_smoke")
    ap.add_argument("--out", default=str(ROOT / "results" / "runs" / "sparql-smoke.jsonl"))
    a = ap.parse_args()

    validator = jsonschema.Draft202012Validator(json.loads(results.SCHEMA_PATH.read_text()))
    cat, sch = warehouse.catalog_schema()
    rows_raw = warehouse.execute(
        f"SELECT row_json FROM {cat}.{sch}.{a.results_table} WHERE run_tag = '{a.run_tag}' ORDER BY written_at"
    )
    out_rows = []
    for (rj,) in rows_raw:
        r = json.loads(rj)
        r.setdefault("track", "sparql")
        r.setdefault("query_language", "sparql")
        r.setdefault("reported_status", r.get("status"))
        r.setdefault("reported_reason", None)
        if r.get("phase") == "query" and r.get("status") == "ok" and r.get("correct") is not None:
            r.setdefault("correctness_basis", "expected_sparql")
        elif r.get("phase") == "query" and r.get("status") == "ok":
            r.setdefault("correctness_basis", "unverified")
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
