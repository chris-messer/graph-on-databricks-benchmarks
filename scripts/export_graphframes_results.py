#!/usr/bin/env python
"""Export scrubbed, schema-validated GraphFrames classic benchmark rows into results/runs/.

Supports reading either from:
- UC Volume JSONL files under /Volumes/<catalog>/<schema>/<volume>/results_graphframes/ (default;
  uses the Databricks Files API without requiring a running SQL warehouse), or
- Delta table <catalog>.<schema>.analysis_results_graphframes (when --source delta is given).

Usage:
    python scripts/export_graphframes_results.py \
        --profile <your-profile> --catalog <catalog> --schema graph_bench --volume bench \
        --run-ids <run_id_2w>,<run_id_4w>,<run_id_8w> \
        --out results/runs/classic-analysis-graphframes.jsonl
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from graphbench import results  # noqa: E402

DEFAULT_OUT = ROOT / "results" / "runs" / "classic-analysis-graphframes.jsonl"
_SENSITIVE_NET = re.compile(r"spark://[^\s\"']+|ip-\d+-\d+-\d+-\d+[^\s\"']*|\b10\.\d+\.\d+\.\d+(?::\d+)?\b")


def _clean_row(r: dict) -> dict:
    r = dict(r)
    r.pop("run_tag", None)
    comp = dict(r.get("compute") or {})
    comp.pop("spark_master", None)
    r["compute"] = comp
    if r.get("reported_status") is None:
        r["reported_status"] = r.get("status")
    if "reported_reason" not in r:
        r["reported_reason"] = None
    if isinstance(r.get("error"), str):
        r["error"] = _SENSITIVE_NET.sub("[redacted]", r["error"])
    # Fix unverified PageRank sanity check when raw_rank_sum ~ N (GraphFrames scores are unnormalized by N).
    if r.get("query_id") == "pagerank" and r.get("status") == "ok":
        det = r.get("correctness_detail") or {}
        summ = (r.get("metrics") or {}).get("summary") or {}
        if det.get("oracle") == "unverified" and not det.get("sanity_checks_ok"):
            raw_sum = float(summ.get("raw_rank_sum", 0.0))
            norm_sum = float(summ.get("normalized_rank_sum", 0.0))
            if raw_sum > 0.0 and abs(norm_sum - 1.0) <= 1e-6 and summ.get("top_k"):
                r["correct"] = None
                r["correctness_flag"] = "unverified"
                r["correctness_basis"] = "unverified"
                r["correctness_detail"] = {**det, "sanity_checks_ok": True}
    return results.scrub(r)


def _load_from_volume(profile: str, catalog: str, schema: str, volume: str,
                      run_ids: set[str], files: set[str]) -> list[dict]:
    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient(profile=profile)
    dir_path = f"/Volumes/{catalog}/{schema}/{volume}/results_graphframes"
    entries = list(w.files.list_directory_contents(dir_path))
    rows: list[dict] = []
    matched_files: list[str] = []
    for ent in sorted(entries, key=lambda e: e.name or ""):
        name = ent.name or ""
        if not name.endswith(".jsonl"):
            continue
        if files and name not in files:
            continue
        resp = w.files.download(f"{dir_path}/{name}")
        raw = resp.contents.read().decode("utf-8")
        file_rows = [json.loads(line) for line in raw.splitlines() if line.strip()]
        if run_ids:
            file_rows = [r for r in file_rows if r.get("run_id") in run_ids]
        if file_rows:
            matched_files.append(f"{name} ({len(file_rows)} rows)")
            rows.extend(file_rows)
    if not rows:
        raise SystemExit(f"No matching GraphFrames rows found in {dir_path}")
    print("loaded from volume:", ", ".join(matched_files))
    return rows


def _load_from_delta(profile: str, catalog: str, schema: str, run_tag: str, run_ids: set[str]) -> list[dict]:
    os.environ["DATABRICKS_CONFIG_PROFILE"] = profile
    os.environ["GRAPHBENCH_CATALOG"] = catalog
    os.environ["GRAPHBENCH_SCHEMA"] = schema
    from graphbench import warehouse

    where = []
    if run_tag:
        where.append(f"run_tag = '{run_tag}'")
    if run_ids:
        id_list = ", ".join(f"'{rid}'" for rid in sorted(run_ids))
        where.append(f"run_id IN ({id_list})")
    clause = ("WHERE " + " AND ".join(where)) if where else ""
    raw = warehouse.execute(
        f"SELECT row_json FROM {catalog}.{schema}.analysis_results_graphframes {clause} ORDER BY written_at"
    )
    rows = [json.loads(rj) for (rj,) in raw]
    if not rows:
        raise SystemExit(f"No matching rows in {catalog}.{schema}.analysis_results_graphframes ({clause})")
    print(f"loaded {len(rows)} rows from {catalog}.{schema}.analysis_results_graphframes")
    return rows


def main(argv=None) -> None:
    import jsonschema

    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=["volume", "delta"], default="volume")
    ap.add_argument("--profile", default=os.environ.get("DATABRICKS_CONFIG_PROFILE"))
    ap.add_argument("--catalog", default=os.environ.get("GRAPHBENCH_CATALOG", "chris_messer"))
    ap.add_argument("--schema", default="graph_bench")
    ap.add_argument("--volume", default="bench")
    ap.add_argument("--run-tag", default="classic_final_v1")
    ap.add_argument("--run-ids", default="", help="comma-separated run_id filter")
    ap.add_argument("--files", default="", help="comma-separated JSONL filenames in volume results_graphframes/")
    ap.add_argument("--out", default=str(DEFAULT_OUT))
    a = ap.parse_args(argv)

    run_ids = {x.strip() for x in a.run_ids.split(",") if x.strip()}
    files = {x.strip() for x in a.files.split(",") if x.strip()}

    if a.source == "delta":
        rows = _load_from_delta(a.profile, a.catalog, a.schema, a.run_tag, run_ids)
    else:
        rows = _load_from_volume(a.profile, a.catalog, a.schema, a.volume, run_ids, files)

    # Deduplicate keeping the latest timestamp per (cluster_size, dataset, phase, query_id, run_index)
    dedup: dict[tuple, dict] = {}
    for r in rows:
        sz = (r.get("compute") or {}).get("cluster_size")
        key = (r.get("engine"), sz, r.get("dataset"), r.get("phase"), r.get("query_id"), r.get("run_index"))
        prev = dedup.get(key)
        if prev is None or (r.get("run_id", ""), r.get("timestamp", "")) >= (prev.get("run_id", ""), prev.get("timestamp", "")):
            dedup[key] = r

    ds_order = ["poc", "s100k", "s400k", "s1m", "s1500k", "s2m", "s3m", "s4m", "s5m", "s7m", "s10m", "s15m"]
    sz_order = ["2w", "4w", "8w"]
    ph_order = ["setup", "query", "reload"]

    def _sort_key(r: dict):
        sz = (r.get("compute") or {}).get("cluster_size")
        ds = r.get("dataset")
        ph = r.get("phase")
        return (
            sz_order.index(sz) if sz in sz_order else 99,
            ds_order.index(ds) if ds in ds_order else 99,
            ph_order.index(ph) if ph in ph_order else 9,
            r.get("timestamp") or "",
        )

    cleaned = [_clean_row(r) for r in sorted(dedup.values(), key=_sort_key)]
    validator = jsonschema.Draft202012Validator(json.loads(results.SCHEMA_PATH.read_text()))
    for i, r in enumerate(cleaned):
        errs = list(validator.iter_errors(r))
        if errs:
            raise SystemExit(f"row {i} ({r.get('dataset')}/{r.get('query_id')}) fails schema: {errs[0].message}")

    out_path = Path(a.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w") as fh:
        for r in cleaned:
            fh.write(json.dumps(r) + "\n")
    rel = out_path.relative_to(ROOT) if out_path.is_relative_to(ROOT) else out_path
    print(f"wrote {len(cleaned)} schema-valid scrubbed rows to {rel}")


if __name__ == "__main__":
    main()
