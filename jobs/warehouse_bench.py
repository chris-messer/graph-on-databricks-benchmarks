"""Databricks job: run the Cypher-to-SQL engines (gsql2rsql, prograph) on a SQL warehouse against the Delta
tables, one dataset at a time, and append every result row to a Delta table.

    {catalog}.{schema}.{results_table}   one row per results row (status, timings, rows, correctness, row_json)

It uses the same runner as everywhere else (graphbench.run.run_pair), so rows follow results.schema.json. Each
(engine, dataset) pair is written as soon as it finishes, and pairs already in the table for this run tag and
warehouse size are skipped, so a rerun picks up where a failed run stopped. Expected answers come from the volume
(expected.json from the build job). Sizes without them are marked unverified, and the summary compares the two
engines' result hashes instead.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

ENGINES = ["gsql2rsql_warehouse", "prograph_warehouse"]


def runs_for(nodes: int) -> int:
    """Runs per query (1 cold + warm), matching the earlier warehouse runs: 4 up to 400k nodes, 3 up to 1.2M."""
    if nodes <= 450_000:
        return 4
    if nodes <= 1_200_000:
        return 3
    return 2


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--datasets", required=True, help="comma-separated, run in this order; empty = nothing")
    ap.add_argument("--engines", default=",".join(ENGINES))
    ap.add_argument("--warehouse-name", required=True)
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--schema", required=True)
    ap.add_argument("--volume", default="bench")
    ap.add_argument("--dataset-root", default="datasets_spark")
    ap.add_argument("--table-prefix", default="spark_")
    ap.add_argument("--results-table", default="warehouse_bench_results")
    ap.add_argument("--run-tag", default="scale")
    ap.add_argument("--timeout-s", type=float, default=600.0)
    ap.add_argument("--repo-root", required=True)
    a = ap.parse_args()
    dsets = [d for d in a.datasets.split(",") if d.strip()]
    if not dsets:
        print("no datasets for this task")
        return

    os.environ.update(GRAPHBENCH_CATALOG=a.catalog, GRAPHBENCH_SCHEMA=a.schema,
                      GRAPHBENCH_VOLUME=f"/Volumes/{a.catalog}/{a.schema}/{a.volume}",
                      GRAPHBENCH_DATASET_ROOT=a.dataset_root, GRAPHBENCH_TABLE_PREFIX=a.table_prefix,
                      GRAPHBENCH_WAREHOUSE_NAME=a.warehouse_name, GRAPHBENCH_TIMEOUT_S=str(a.timeout_s),
                      GRAPHBENCH_DATA_DIR=tempfile.mkdtemp(prefix="graphbench_"))
    sys.path.insert(0, a.repo_root)

    from pyspark.sql import SparkSession

    from graphbench import run, spec, warehouse
    from graphbench.graph_schema import table_names

    spark = SparkSession.builder.getOrCreate()
    table = f"{a.catalog}.{a.schema}.{a.results_table}"
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {table} (
        run_tag STRING, run_id STRING, engine STRING, engine_version STRING, dataset STRING, nodes BIGINT,
        edges BIGINT, warehouse_size STRING, serverless BOOLEAN, phase STRING, query_id STRING, run_index INT,
        run_kind STRING, status STRING, rows BIGINT, correct BOOLEAN, correctness_flag STRING,
        correctness_detail STRING, result_hash STRING, e2e_ms DOUBLE, engine_ms DOUBLE, translate_ms DOUBLE,
        error STRING, known_issue STRING, timeout_s DOUBLE, written_at TIMESTAMP, row_json STRING)""")
    wh = warehouse.descriptor()
    size = wh.get("warehouse_size")
    print(f"warehouse size {size}, serverless {wh.get('serverless')}", flush=True)
    done = {(r.engine, r.dataset) for r in spark.sql(
        f"SELECT DISTINCT engine, dataset FROM {table} WHERE run_tag = '{a.run_tag}' AND warehouse_size = '{size}'"
    ).collect()}
    qids = spec.query_ids()
    out_dir = Path(tempfile.mkdtemp(prefix="graphbench_out_"))
    child_env = {}
    if "prograph_warehouse" in a.engines:
        # prograph needs pyarrow >= 20, and the serverless environment pins an older one that may not be replaced.
        # Install both into a private folder and run prograph in a child process that puts it first on its path.
        import subprocess

        pkgs = tempfile.mkdtemp(prefix="graphbench_prograph_")
        subprocess.run([sys.executable, "-m", "pip", "install", "--quiet", "--target", pkgs, "--no-deps",
                        "--ignore-requires-python", "pyarrow>=20,<24", "prograph==1.5.0"], check=True)
        child_env["prograph_warehouse"] = pkgs
    vol_out = f"/Volumes/{a.catalog}/{a.schema}/{a.volume}/results_warehouse/{a.run_tag}"
    os.makedirs(vol_out, exist_ok=True)

    for ds in dsets:
        nodes_t, edges_t = table_names(a.catalog, a.schema, ds)
        n = spark.table(nodes_t).count()
        e = spark.table(edges_t).count()
        runs = runs_for(n)
        for eng in a.engines.split(","):
            if (eng, ds) in done:
                print(f"skip {eng} {ds}: already in {a.results_table}", flush=True)
                continue
            run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + f"-job-{a.run_tag}"
            out = out_dir / f"{eng}-{ds}-{size}.jsonl"
            t0 = time.time()
            print(f"== {eng} {ds} ({n:,} nodes) on {size}: {len(qids)} queries x {runs}", flush=True)
            if eng in child_env:
                # The child cannot use the job's runtime credentials, so it gets the host and a token through its
                # environment. Runtime tokens last about an hour, so each query gets its own child with a freshly
                # fetched token; the stall guard bounds a child at runs x (timeout + 60 s), under an hour.
                for qid in qids:
                    cfg = warehouse.workspace_client().config
                    token = cfg.authenticate().get("Authorization", "").split(" ", 1)[-1]
                    os.environ.update(PYTHONPATH=child_env[eng] + os.pathsep + a.repo_root,
                                      GRAPHBENCH_PKG_DIR=child_env[eng], DATABRICKS_HOST=cfg.host,
                                      DATABRICKS_TOKEN=token)
                    try:
                        pair = run.run_isolated(eng, ds, [qid], runs, out, run_id, a.timeout_s, mem_limit_mb=None)
                    finally:
                        for k in ("PYTHONPATH", "DATABRICKS_HOST", "DATABRICKS_TOKEN"):
                            os.environ.pop(k, None)
                    print("PAIR " + json.dumps({**pair, "query": qid}), flush=True)
            else:
                run.run_pair(eng, ds, qids, runs, out, run_id, a.timeout_s)
            rows = [json.loads(x) for x in out.read_text().splitlines()] if out.exists() else []
            setups = [r for r in rows if r.get("phase") == "setup"]
            rows = setups[:1] + [r for r in rows if r.get("phase") != "setup"]  # one setup row per pair
            recs = []
            for r in rows:
                sc = r.get("scale") or {}
                if not sc.get("nodes"):
                    r["scale"] = {**sc, "nodes": n, "edges": e, "build": "databricks_jobs"}
                if (eng == "gsql2rsql_warehouse" and r.get("query_id") == "q5_vlp_unbounded"
                        and r.get("status") == "ok" and r.get("correct") is None):
                    r.update(correct=False, correctness_flag="silent_wrong_answer",
                             correctness_detail="known issue: unbounded paths capped at 10 hops (no expected "
                                                "answers at this size)")
                comp = r.get("compute") or {}
                recs.append({
                    "run_tag": a.run_tag, "run_id": r.get("run_id"), "engine": eng,
                    "engine_version": r.get("engine_version"), "dataset": ds, "nodes": n, "edges": e,
                    "warehouse_size": comp.get("warehouse_size") or size, "serverless": comp.get("serverless"),
                    "phase": r.get("phase"), "query_id": r.get("query_id"), "run_index": r.get("run_index"),
                    "run_kind": r.get("run_kind"), "status": r.get("status"), "rows": r.get("rows"),
                    "correct": r.get("correct"), "correctness_flag": r.get("correctness_flag"),
                    "correctness_detail": (str(r.get("correctness_detail"))[:2000]
                                           if r.get("correctness_detail") is not None else None),
                    "result_hash": r.get("result_hash"),
                    "e2e_ms": float(r["e2e_ms"]) if r.get("e2e_ms") is not None else None,
                    "engine_ms": float(r["engine_ms"]) if r.get("engine_ms") is not None else None,
                    "translate_ms": float(r["translate_ms"]) if r.get("translate_ms") is not None else None,
                    "error": (r.get("error") or None) and r["error"][:2000], "known_issue": r.get("known_issue"),
                    "timeout_s": a.timeout_s, "written_at": datetime.now(timezone.utc),
                    "row_json": json.dumps(r)})
            if recs:
                schema = spark.table(table).schema
                tuples = [tuple(rec[f.name] for f in schema.fields) for rec in recs]
                spark.createDataFrame(tuples, schema=schema).write.mode("append").saveAsTable(table)
                with open(f"{vol_out}/{out.name}", "w") as f:
                    f.write("\n".join(rec["row_json"] for rec in recs) + "\n")
            st = {}
            for r in rows:
                st[r.get("status")] = st.get(r.get("status"), 0) + 1
            print(f"PAIR_DONE {eng} {ds} {size} in {time.time() - t0:.0f} s: {len(recs)} rows {st}", flush=True)
    print("WAREHOUSE_BENCH_COMPLETE")


if __name__ == "__main__":
    main()
