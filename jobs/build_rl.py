"""Databricks job: read one dataset's Delta tables and write the files the apps load, into the UC volume.

    {volume}/{dataset_root}/{dataset}/nodes.parquet, edges.parquet   (Delta export, for NetworkX)
                                       graph.rl                       (Relate store built from that export)
                                       expected.json                  (reference answers from the same data)
                                       manifest.json                  (sizes, timings, build method)

Parquet is exported by Spark as one sorted file per table. The .rl and expected answers are built on the job's
driver from local copies, because the Relate writer needs a local file it can update in place.
"""
from __future__ import annotations

import argparse
import json
import os
import resource
import shutil
import sys
import tempfile
import time


LIGHT_QUERIES = ["q1_one_hop", "q2_topk_then_match", "q4_vlp_bounded", "q5_vlp_unbounded", "q6_point_two_hop",
                 "q7_single_sourced_critical"]


def _peak_rss_mb() -> float:
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True)
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--schema", required=True)
    ap.add_argument("--volume", required=True)
    ap.add_argument("--table-prefix", default="spark_")
    ap.add_argument("--dataset-root", default="datasets_spark")
    ap.add_argument("--repo-root", required=True)
    ap.add_argument("--reference-engines", default="relate_local,networkx_local")
    ap.add_argument("--networkx-max-nodes", type=int, default=3_000_000,
                    help="skip the NetworkX cross-check above this size (it needs about 7 GB per million nodes)")
    ap.add_argument("--timeout-s", type=float, default=600.0)
    ap.add_argument("--max-rl-nodes", type=int, default=7_500_000,
                    help="skip graph.rl above this size: the build peaks at about 4.2 GB per million nodes, and a "
                         "serverless driver has about 31.5 GB")
    ap.add_argument("--peer-reference-table", default="",
                    help="where no reference engine runs, write expected_prograph.json from prograph's results in "
                         "this warehouse results table (base warehouse, run tag 'scale')")
    ap.add_argument("--light-reference-nodes", type=int, default=2_500_000,
                    help="above this size the reference answers cover only the light query set (q3 times out)")
    a = ap.parse_args()
    sys.path.insert(0, a.repo_root)
    os.environ["RELATE_TELEMETRY"] = "off"

    from pyspark.sql import SparkSession

    import graphbench.graph_schema as gs
    from graphbench import spec

    spark = SparkSession.builder.getOrCreate()
    ds = a.dataset
    vol_dir = f"/Volumes/{a.catalog}/{a.schema}/{a.volume}/{a.dataset_root}/{ds}"
    local_root = tempfile.mkdtemp(prefix="graphbench_")
    os.environ["GRAPHBENCH_DATA_DIR"] = local_root
    local = os.path.join(local_root, ds)
    os.makedirs(local, exist_ok=True)
    os.makedirs(vol_dir, exist_ok=True)
    nodes_t, edges_t = gs.table_names(a.catalog, a.schema, ds, prefix=a.table_prefix)
    timings: dict[str, float] = {}

    t0 = time.time()
    for name, table, cols, keys in (("nodes", nodes_t, gs.NODE_COLUMNS, ["id"]),
                                    ("edges", edges_t, gs.EDGE_COLUMNS, ["src", "dst", "type"])):
        tmp = f"{vol_dir}/_export_{name}"
        (spark.table(table).select(*[c for c, _ in cols]).repartition(1).sortWithinPartitions(*keys)
         .write.mode("overwrite").parquet(tmp))
        part = next(f for f in sorted(os.listdir(tmp)) if f.startswith("part-") and f.endswith(".parquet"))
        shutil.copyfile(f"{tmp}/{part}", f"{local}/{name}.parquet")
        shutil.rmtree(tmp, ignore_errors=True)
    timings["export_s"] = round(time.time() - t0, 1)

    import pyarrow.parquet as pq

    nmeta, emeta = pq.ParquetFile(f"{local}/nodes.parquet"), pq.ParquetFile(f"{local}/edges.parquet")
    n_nodes, n_edges = nmeta.metadata.num_rows, emeta.metadata.num_rows
    labels = pq.read_table(f"{local}/nodes.parquet", columns=["label"]).column("label").value_counts().to_pylist()
    types = pq.read_table(f"{local}/edges.parquet", columns=["type"]).column("type").value_counts().to_pylist()
    print(f"EXPORTED {ds}: {n_nodes:,} nodes, {n_edges:,} edges in {timings['export_s']} s", flush=True)

    from graphbench.rl_build import build_rl_streaming

    rl_stats, rl_skipped = None, None
    if n_nodes > a.max_rl_nodes:
        rl_skipped = (f"not run: out of memory building on serverless (needs about {n_nodes / 1e6 * 4.2:.0f} GB, "
                      f"serverless gives about 31.5 GB); Parquet only, NetworkX runs and Relate does not")
    else:
        t0 = time.time()
        rl_stats = build_rl_streaming(local, f"{local}/graph.rl")
        timings["rl_build_s"] = round(time.time() - t0, 1)
    rss_after_build = _peak_rss_mb()
    print(f"RL_BUILT {ds}: {timings.get('rl_build_s')} s, peak RSS {rss_after_build} MB", flush=True)

    from graphbench import reference

    engines = [e for e in a.reference_engines.split(",") if e]
    if n_nodes > a.networkx_max_nodes:
        engines = [e for e in engines if e != "networkx_local"]
    if rl_skipped:
        engines = [e for e in engines if e != "relate_local"]
    qids = LIGHT_QUERIES if n_nodes > a.light_reference_nodes else None
    os.environ["GRAPHBENCH_TIMEOUT_S"] = str(a.timeout_s)
    t0 = time.time()
    ref = reference.build(ds, a.timeout_s, engines=engines, query_ids=qids) if engines else {"queries": {}}
    timings["reference_s"] = round(time.time() - t0, 1)

    peer = None
    if not engines and a.peer_reference_table:
        hits = spark.sql(f"""
            SELECT query_id, result_hash, rows, count(*) AS n FROM {a.peer_reference_table}
            WHERE engine = 'prograph_warehouse' AND dataset = '{ds}' AND run_tag = 'scale'
              AND warehouse_size = 'Small' AND phase = 'query' AND status = 'ok'
            GROUP BY query_id, result_hash, rows""").collect()
        best = {}
        for h in hits:
            if h.query_id not in best or h.n > best[h.query_id].n:
                best[h.query_id] = h
        peer = {"dataset": ds, "oracle": "prograph_warehouse", "queries": {
            q: {"engine": "prograph_warehouse", "oracle": "prograph_warehouse", "rows": h.rows,
                "hash": h.result_hash, "signatures": None} for q, h in best.items()}}
        with open(f"{local}/expected_prograph.json", "w") as f:
            json.dump(peer, f)
        print(f"PEER_REFERENCE {ds}: {len(best)} queries from prograph_warehouse", flush=True)

    import psutil

    manifest = {
        "dataset": ds, "clusters": spec.dataset(ds)["clusters"], "seed": spec.load()["generator"]["seed"],
        "nodes": n_nodes, "edges": n_edges,
        "nodes_by_label": {d["values"]: d["counts"] for d in labels},
        "edges_by_type": {d["values"]: d["counts"] for d in types},
        "build_method": "databricks_jobs",
        "parquet_mb": {f: round(os.path.getsize(f"{local}/{f}") / 1e6, 2) for f in ("nodes.parquet", "edges.parquet")},
        "rl_build": rl_stats, "rl_skipped": rl_skipped, "timings": timings, "reference_engines": engines,
        "reference_queries": qids or "all",
        "peer_reference": {"engine": "prograph_warehouse", "queries": sorted(peer["queries"])} if peer else None,
        "driver": {"memory_total_mb": round(psutil.virtual_memory().total / 2**20),
                   "cpu_count": os.cpu_count(), "peak_rss_after_rl_build_mb": rss_after_build,
                   "peak_rss_mb": _peak_rss_mb()},
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    with open(f"{local}/manifest.json", "w") as f:
        json.dump(manifest, f, indent=2)

    t0 = time.time()
    for name in ("nodes.parquet", "edges.parquet", "graph.rl", "expected.json", "expected_prograph.json",
                 "manifest.json"):
        if os.path.exists(f"{local}/{name}"):
            shutil.copyfile(f"{local}/{name}", f"{vol_dir}/{name}")
    timings["upload_s"] = round(time.time() - t0, 1)
    shutil.rmtree(local_root, ignore_errors=True)

    xc = {q: {n: c.get("status") for n, c in v.get("cross_check", {}).items()} for q, v in ref["queries"].items()}
    print("BUILD_RESULT " + json.dumps({"dataset": ds, "nodes": n_nodes, "edges": n_edges,
                                        "rl_mb": round(rl_stats["bytes"] / 1e6, 1) if rl_stats else None,
                                        "rl_skipped": rl_skipped, "timings": timings,
                                        "driver": manifest["driver"], "cross_check": xc}))


if __name__ == "__main__":
    main()
