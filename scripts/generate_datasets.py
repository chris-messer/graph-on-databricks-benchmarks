#!/usr/bin/env python
"""Generate benchmark datasets and publish them to Databricks.

For each dataset in benchmarks/spec.yaml:
  1. generate the seeded graph and write typed Parquet to data/<dataset>/
  2. build the Relate store data/<dataset>/graph.rl from that Parquet
     (--no-rl skips this: NetworkX and the warehouse need only the Parquet; for sizes where the Relate build
     is too slow to be practical)
  3. --reference: compute reference answers (Relate, cross-checked with NetworkX) -> expected.json
  4. --upload: copy the files to the UC volume  <volume>/datasets/<dataset>/
  5. --delta: create Delta tables <catalog>.<schema>.nodes_<dataset> / edges_<dataset> from the Parquet

    python scripts/generate_datasets.py --datasets poc,s100k --reference --upload --delta
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
os.environ.setdefault("RELATE_TELEMETRY", "off")

from graphbench import datasets, spec  # noqa: E402
from graphbench.graph_schema import table_names  # noqa: E402


def volume_path() -> str:
    from graphbench import warehouse

    catalog, schema = warehouse.catalog_schema()
    return os.environ.get("GRAPHBENCH_VOLUME", f"/Volumes/{catalog}/{schema}/bench")


def generate(ds: str, rebuild: bool, rl: bool = True, stream_rl: bool = False) -> dict:
    out = datasets.dataset_dir(ds)
    if (out / "manifest.json").exists() and ((out / "graph.rl").exists() or not rl) and not rebuild:
        print(f"[{ds}] already generated; use --rebuild to regenerate")
        return datasets.read_manifest(out)
    cfg = spec.dataset(ds)
    seed = spec.load()["generator"]["seed"]
    t0 = time.time()
    if stream_rl:
        c = datasets.generate_to_parquet(cfg["clusters"], seed, out)
        gen_s = round(time.time() - t0, 1)
        n_nodes, n_edges, by_label, by_type = c["nodes"], c["edges"], c["nodes_by_label"], c["edges_by_type"]
    else:
        nodes, edges = datasets.generate(cfg["clusters"], seed)
        gen_s = round(time.time() - t0, 1)
        datasets.write_parquet(nodes, edges, out)
        n_nodes, n_edges = len(nodes), len(edges)
        by_label, by_type = dict(Counter(n["label"] for n in nodes)), dict(Counter(e["type"] for e in edges))
        del nodes, edges
    print(f"[{ds}] generated {n_nodes:,} nodes / {n_edges:,} edges in {gen_s}s")
    manifest = {"dataset": ds, "clusters": cfg["clusters"], "seed": seed, "nodes": n_nodes, "edges": n_edges,
                "nodes_by_label": by_label, "edges_by_type": by_type, "generate_s": gen_s,
                "parquet_mb": {f: round((out / f).stat().st_size / 1e6, 2) for f in ("nodes.parquet", "edges.parquet")}}
    if not rl:
        manifest["rl_build"] = None
        manifest["generated_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        (out / "manifest.json").write_text(json.dumps(manifest, indent=2))
        return manifest
    from graphbench.rl_build import build_rl, build_rl_streaming

    if stream_rl:
        stats = build_rl_streaming(out, str(out / "graph.rl"))
    else:
        rows_n, rows_e = datasets.read_rows(out)
        stats = build_rl(rows_n, rows_e, str(out / "graph.rl"))
        del rows_n, rows_e
    print(f"[{ds}] built graph.rl: {stats}")
    manifest["rl_build"] = stats
    manifest["generated_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2))
    return manifest


def upload(ds: str) -> None:
    from graphbench.warehouse import workspace_client

    w = workspace_client()
    base = f"{volume_path()}/datasets/{ds}"
    for f in datasets.FILES:
        p = datasets.dataset_dir(ds) / f
        if not p.exists():
            print(f"[{ds}] skip upload of missing {f}")
            continue
        t0 = time.time()
        with open(p, "rb") as fh:
            w.files.upload(f"{base}/{f}", fh, overwrite=True)
        print(f"[{ds}] uploaded {f} ({p.stat().st_size / 1e6:.1f} MB) in {time.time() - t0:.1f}s")


def create_delta(ds: str) -> None:
    from graphbench import warehouse

    catalog, schema = warehouse.catalog_schema()
    nodes_t, edges_t = table_names(catalog, schema, ds)
    base = f"{volume_path()}/datasets/{ds}"
    conn = warehouse.connect()
    try:
        for table, f in ((nodes_t, "nodes.parquet"), (edges_t, "edges.parquet")):
            t0 = time.time()
            warehouse.execute(f"CREATE OR REPLACE TABLE {table} AS "
                              f"SELECT * FROM read_files('{base}/{f}', format => 'parquet')", conn)
            n = warehouse.execute(f"SELECT count(*) FROM {table}", conn)[0][0]
            print(f"[{ds}] created {table} ({n:,} rows) in {time.time() - t0:.1f}s")
    finally:
        conn.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--datasets", required=True)
    ap.add_argument("--rebuild", action="store_true")
    ap.add_argument("--no-rl", action="store_true", help="skip the Relate store (Parquet only)")
    ap.add_argument("--reference", action="store_true")
    ap.add_argument("--upload", action="store_true")
    ap.add_argument("--delta", action="store_true")
    ap.add_argument("--timeout-s", type=float, default=600.0)
    ap.add_argument("--stream", action="store_true",
                    help="write Parquet and build graph.rl in batches (lower memory, for the largest datasets)")
    ap.add_argument("--reference-engines", default=None,
                    help="comma-separated subset of the spec's reference engines (e.g. relate_local when the "
                         "graph is too big for NetworkX on this machine)")
    ap.add_argument("--reference-queries", default=None, help="comma-separated query ids for the reference build")
    a = ap.parse_args()
    for ds in a.datasets.split(","):
        generate(ds, a.rebuild, rl=not a.no_rl, stream_rl=a.stream)
        if a.reference:
            from graphbench import reference

            os.environ["GRAPHBENCH_TIMEOUT_S"] = str(a.timeout_s)
            reference.build(ds, a.timeout_s,
                            engines=a.reference_engines.split(",") if a.reference_engines else None,
                            query_ids=a.reference_queries.split(",") if a.reference_queries else None)
            print(f"[{ds}] wrote expected.json")
        if a.upload:
            upload(ds)
        if a.delta:
            create_delta(ds)


if __name__ == "__main__":
    main()
