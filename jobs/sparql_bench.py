"""Databricks serverless job: run the SPARQL-to-SQL engine (ontop_warehouse) on a SQL warehouse
against the Delta tables and append every result row to a dedicated Delta results table.

    {catalog}.{schema}.{results_table}   one row per results row (status, timings, rows, correctness, row_json)

Does not alter existing Cypher/analysis results tables, UC volume files, or apps. Expected answers come from
expected_sparql.json (or are derived in memory from the UC volume's expected.json without mutating it).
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

ENGINES = ["ontop_warehouse"]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--datasets", default="s100k", help="comma-separated, default s100k")
    ap.add_argument("--engines", default=",".join(ENGINES))
    ap.add_argument("--warehouse-name", default="Serverless Starter Warehouse")
    ap.add_argument("--catalog", default="messer_sandbox_catalog")
    ap.add_argument("--schema", default="graph_bench")
    ap.add_argument("--volume", default="bench")
    ap.add_argument("--dataset-root", default="datasets_spark")
    ap.add_argument("--table-prefix", default="spark_")
    ap.add_argument("--results-table", default="sparql_bench_results")
    ap.add_argument("--run-tag", default="sparql_smoke")
    ap.add_argument("--runs", type=int, default=4)
    ap.add_argument("--timeout-s", type=float, default=600.0)
    ap.add_argument("--repo-root", required=True)
    a = ap.parse_args()

    dsets = [d.strip() for d in a.datasets.split(",") if d.strip()]
    if not dsets:
        print("no datasets specified")
        return

    os.environ.update(
        GRAPHBENCH_CATALOG=a.catalog,
        GRAPHBENCH_SCHEMA=a.schema,
        GRAPHBENCH_VOLUME=f"/Volumes/{a.catalog}/{a.schema}/{a.volume}",
        GRAPHBENCH_DATASET_ROOT=a.dataset_root,
        GRAPHBENCH_TABLE_PREFIX=a.table_prefix,
        GRAPHBENCH_WAREHOUSE_NAME=a.warehouse_name,
        GRAPHBENCH_TIMEOUT_S=str(a.timeout_s),
        GRAPHBENCH_DATA_DIR=tempfile.mkdtemp(prefix="graphbench_sparql_"),
    )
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
    spark.sql(f"DELETE FROM {table} WHERE run_tag = '{a.run_tag}'")

    wh = warehouse.descriptor()
    size = wh.get("warehouse_size")
    print(f"warehouse size {size}, serverless {wh.get('serverless')}", flush=True)
    qids = spec.query_ids()
    out_dir = Path(tempfile.mkdtemp(prefix="graphbench_sparql_out_"))

    for ds in dsets:
        nodes_t, edges_t = table_names(a.catalog, a.schema, ds)
        n = spark.table(nodes_t).count()
        e = spark.table(edges_t).count()
        for eng in [x.strip() for x in a.engines.split(",") if x.strip()]:
            run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + f"-job-{a.run_tag}"
            out = out_dir / f"{eng}-{ds}-{size}.jsonl"
            t0 = time.time()
            print(f"== {eng} {ds} ({n:,} nodes) on {size}: {len(qids)} queries x {a.runs}", flush=True)
            run.run_pair(eng, ds, qids, a.runs, out, run_id, a.timeout_s)
            rows = [json.loads(x) for x in out.read_text().splitlines()] if out.exists() else []
            recs = []
            for r in rows:
                sc = r.get("scale") or {}
                if not sc.get("nodes"):
                    r["scale"] = {**sc, "nodes": n, "edges": e, "build": "databricks_jobs"}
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
                    "row_json": json.dumps(r),
                })
            if recs:
                schema = spark.table(table).schema
                tuples = [tuple(rec[f.name] for f in schema.fields) for rec in recs]
                spark.createDataFrame(tuples, schema=schema).write.mode("append").saveAsTable(table)
            st = {}
            for r in rows:
                st[r.get("status")] = st.get(r.get("status"), 0) + 1
            print(f"PAIR_DONE {eng} {ds} {size} in {time.time() - t0:.0f} s: {len(recs)} rows {st}", flush=True)
    print("SPARQL_BENCH_COMPLETE")


if __name__ == "__main__":
    main()
