#!/usr/bin/env python
"""Scrub raw result files and copy them into results/runs/ for committing.

Raw files (results/_raw/, gitignored) can contain error messages with workspace details. This drops
ID/host fields, redacts URLs, hostnames, IDs and emails in every string, validates each row against
benchmarks/results.schema.json, and writes results/runs/<name>.jsonl.

    python scripts/publish_results.py results/_raw/app-medium-A.jsonl [more files] [--name NAME]
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from graphbench import results  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("files", nargs="+")
    ap.add_argument("--name", default=None, help="output file stem (default: input file stem)")
    a = ap.parse_args()
    try:
        import jsonschema

        validator = jsonschema.Draft202012Validator(json.loads(results.SCHEMA_PATH.read_text()))
    except ImportError:
        validator = None
        print("jsonschema not installed; skipping schema validation")
    out_dir = ROOT / "results" / "runs"
    out_dir.mkdir(parents=True, exist_ok=True)
    rows = []
    for f in a.files:
        rows.extend(results.scrub(r) for r in results.read(Path(f)))
    if validator:
        for i, r in enumerate(rows):
            errs = list(validator.iter_errors(r))
            if errs:
                raise SystemExit(f"row {i} fails the schema: {errs[0].message}")
    name = a.name or Path(a.files[0]).stem
    out = out_dir / f"{name}.jsonl"
    with open(out, "w") as fh:
        for r in rows:
            fh.write(json.dumps(r) + "\n")
    print(f"wrote {len(rows)} rows to {out.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
