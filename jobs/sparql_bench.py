"""Databricks serverless job: run the SPARQL-to-SQL engine (ontop_warehouse) on a SQL warehouse
against the Delta tables across the full dataset ladder and append every result row to a dedicated
Delta results table.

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
DEFAULT_DATASETS = "s100k,s400k,s1m,s1500k,s2m,s3m,s4m,s5m,s7m,s10m,s15m"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--datasets", default=DEFAULT_DATASETS, help="comma-separated datasets")
    ap.add_argument("--engines", default=",".join(ENGINES))
    ap.add_argument("--warehouse-name", default="Serverless Starter Warehouse")
    ap.add_argument("--catalog", default="messer_sandbox_catalog")
    ap.add_argument("--schema", default="graph_bench")
    ap.add_argument("--volume", default="bench")
    ap.add_argument("--dataset-root", default="datasets_spark")
    ap.add_argument("--table-prefix", default="spark_")
    ap.add_argument("--results-table", default="sparql_bench_results")
    ap.add_argument("--run-tag", default="sparql_scale")
    ap.add_argument("--runs", type=int, default=4)
    ap.add_argument("--timeout-s", type=float, default=600.0)
    ap.add_argument("--overwrite", action="store_true", help="delete existing rows for --run-tag first")
    ap.add_argument("--overwrite-datasets", action="store_true", help="delete existing rows only for --datasets and --run-tag")
    ap.add_argument("--repo-root", required=True)
    a = ap.parse_args()

    dsets = [d.strip() for d in a.datasets.split(",") if d.strip()]
    if not dsets:
        print("no datasets specified")
        return

    os.environ.update(
        RELATE_TELEMETRY="off",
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
    from graphbench.adapters.ontop_warehouse import resolve_table_names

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
    print(f"warehouse config: {json.dumps(wh)}", flush=True)

    if a.overwrite:
        spark.sql(f"DELETE FROM {table} WHERE run_tag = '{a.run_tag}' AND warehouse_size = '{size}'")
        done = set()
    else:
        if a.overwrite_datasets:
            in_list = ",".join(f"'{d}'" for d in dsets)
            spark.sql(
                f"DELETE FROM {table} WHERE run_tag = '{a.run_tag}' "
                f"AND warehouse_size = '{size}' AND dataset IN ({in_list})"
            )
        done = {
            (r.engine, r.dataset)
            for r in spark.sql(
                f"SELECT DISTINCT engine, dataset FROM {table} "
                f"WHERE run_tag = '{a.run_tag}' AND warehouse_size = '{size}' "
                f"AND phase = 'setup' AND status = 'ok'"
            ).collect()
        }

    qids = spec.query_ids()
    out_dir = Path(tempfile.mkdtemp(prefix="graphbench_sparql_out_"))
    vol_out = f"/Volumes/{a.catalog}/{a.schema}/{a.volume}/results_sparql/{a.run_tag}"
    os.makedirs(vol_out, exist_ok=True)
    batch_rows: dict[tuple[str, str], tuple[int, int, list[dict]]] = {}

    def _to_records(rows: list[dict], eng: str, ds: str, n: int, e: int) -> list[dict]:
        recs = []
        for r in rows:
            sc = r.get("scale") or {}
            if not sc.get("nodes"):
                r["scale"] = {**sc, "nodes": n, "edges": e, "build": "databricks_jobs"}
            r.setdefault("result_from_cache", False)
            if r.get("phase") == "query" and r.get("status") == "ok":
                srv = (r.get("metrics") or {}).get("server") or {}
                if srv.get("result_from_cache"):
                    raise RuntimeError(f"Result cache hit on {ds}/{r.get('query_id')} run {r.get('run_index')}")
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
                "error": r.get("error") or None,
                "known_issue": r.get("known_issue"),
                "timeout_s": a.timeout_s, "written_at": datetime.now(timezone.utc),
                "row_json": json.dumps(r),
            })
        return recs

    for ds in dsets:
        nodes_t, edges_t = resolve_table_names(a.catalog, a.schema, ds)
        if not spark.catalog.tableExists(nodes_t) or not spark.catalog.tableExists(edges_t):
            raise RuntimeError(f"Spark catalog missing tables for {ds}: {nodes_t}, {edges_t}")
        n = spark.table(nodes_t).count()
        e = spark.table(edges_t).count()
        print(f"confirmed tables for {ds}: {nodes_t} ({n:,} rows), {edges_t} ({e:,} rows)", flush=True)

        for eng in [x.strip() for x in a.engines.split(",") if x.strip()]:
            if (eng, ds) in done:
                print(f"skip {eng} {ds} ({size}): already in {a.results_table}", flush=True)
                continue
            run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + f"-job-{a.run_tag}"
            out = out_dir / f"{eng}-{ds}-{size}.jsonl"
            t0 = time.time()
            print(f"== {eng} {ds} ({n:,} nodes) on {size}: {len(qids)} queries x {a.runs}", flush=True)
            run.run_pair(eng, ds, qids, a.runs, out, run_id, a.timeout_s)
            rows = [json.loads(x) for x in out.read_text().splitlines()] if out.exists() else []
            recs = _to_records(rows, eng, ds, n, e)
            if recs:
                schema = spark.table(table).schema
                tuples = [tuple(rec[f.name] for f in schema.fields) for rec in recs]
                spark.createDataFrame(tuples, schema=schema).write.mode("append").saveAsTable(table)
                with open(f"{vol_out}/{out.name}", "w") as f:
                    f.write("\n".join(rec["row_json"] for rec in recs) + "\n")
                batch_rows[(eng, ds)] = (n, e, rows)
            st = {}
            for r in rows:
                st[r.get("status")] = st.get(r.get("status"), 0) + 1
            print(f"PAIR_DONE {eng} {ds} {size} in {time.time() - t0:.0f} s: {len(recs)} rows {st}", flush=True)

    # Backfill any missing server_times after all datasets in this task finish (Query History ingestion can lag 2-4 min).
    pending_pairs = [
        (eng, ds)
        for (eng, ds), (_, _, rows) in batch_rows.items()
        if any(
            r.get("phase") == "query"
            and r.get("status") == "ok"
            and r.get("engine_ms") is None
            and (r.get("metrics") or {}).get("client_window")
            for r in rows
        )
    ]
    if pending_pairs:
        print(f"Backfilling server_times for {len(pending_pairs)} dataset(s)...", flush=True)
        for eng, ds in pending_pairs:
            n, e, rows = batch_rows[(eng, ds)]
            missing = [
                r for r in rows
                if r.get("phase") == "query"
                and r.get("status") == "ok"
                and r.get("engine_ms") is None
                and (r.get("metrics") or {}).get("client_window")
            ]
            windows = [tuple(r["metrics"]["client_window"]) for r in missing]
            server = warehouse.server_times(windows, wait_s=180.0, client_app_substr="graphbench-ontop")
            updated = 0
            for r, st_srv in zip(missing, server):
                if st_srv:
                    if st_srv.get("result_from_cache"):
                        raise RuntimeError(f"Result cache hit on {ds}/{r.get('query_id')} run {r.get('run_index')}")
                    r["engine_ms"] = st_srv["total_time_ms"]
                    r["metrics"] = {**(r.get("metrics") or {}), "server": st_srv}
                    r["result_from_cache"] = False
                    updated += 1
            if updated:
                recs = _to_records(rows, eng, ds, n, e)
                spark.sql(
                    f"DELETE FROM {table} WHERE run_tag = '{a.run_tag}' "
                    f"AND engine = '{eng}' AND dataset = '{ds}' AND warehouse_size = '{size}'"
                )
                schema = spark.table(table).schema
                tuples = [tuple(rec[f.name] for f in schema.fields) for rec in recs]
                spark.createDataFrame(tuples, schema=schema).write.mode("append").saveAsTable(table)
                out_name = f"{eng}-{ds}-{size}.jsonl"
                with open(f"{vol_out}/{out_name}", "w") as f:
                    f.write("\n".join(rec["row_json"] for rec in recs) + "\n")
            print(f"BACKFILL {eng} {ds}: matched {updated}/{len(missing)}", flush=True)
    print("SPARQL_BENCH_COMPLETE")


if __name__ == "__main__":
    main()
