"""Databricks serverless job: capture generated SQL, EXPLAIN FORMATTED plans, and warehouse execution
profile metrics for ontop_warehouse, gsql2rsql_warehouse, and prograph_warehouse on the same SQL warehouse.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def parse_explain(plan_text: str) -> dict:
    """Count physical plan operators in EXPLAIN FORMATTED output."""
    lines = plan_text.splitlines()
    # Physical plan tree is before the numbered operator detail blocks "(1) ..."
    tree_lines = []
    for ln in lines:
        if ln.strip().startswith("(") and ")" in ln.strip()[:6]:
            break
        tree_lines.append(ln)
    tree = "\n".join(tree_lines)
    return {
        "scan_parquet": len(re.findall(r"(?:Photon)?Scan parquet|BatchScan", tree)),
        "exchange_shuffle": len(re.findall(r"(?:Photon)?ShuffleExchangeSink|\b(?:Photon)?ShuffleExchange\b|\bExchange\b", tree)),
        "broadcast_exchange": len(re.findall(r"(?:Photon)?BroadcastExchange", tree)),
        "broadcast_hash_join": len(re.findall(r"(?:Photon)?BroadcastHashJoin", tree)),
        "sort_merge_join": len(re.findall(r"(?:Photon)?SortMergeJoin", tree)),
        "shuffled_hash_join": len(re.findall(r"(?:Photon)?ShuffledHashJoin", tree)),
        "nested_loop_join": len(re.findall(r"(?:Photon)?BroadcastNestedLoopJoin|CartesianProduct", tree)),
        "union": len(re.findall(r"(?:Photon)?Union\b", tree)),
        "hash_aggregate": len(re.findall(r"(?:Photon)?(?:HashAggregate|GroupingAgg)", tree)),
        "take_ordered": len(re.findall(r"(?:Photon)?(?:TakeOrderedAndProject|TopK)", tree)),
        "sort": len(re.findall(r"\b(?:Photon)?Sort\b", tree)),
        "has_photon": "Photon" in tree,
        "has_recursive_cte": "UnionLoop" in plan_text or "Recursive" in plan_text or "WITH RECURSIVE" in plan_text,
        "plan_lines": len(lines),
    }


def _run_explain(conn, sql: str) -> tuple[str | None, dict | None, str | None]:
    try:
        with conn.cursor() as cur:
            cur.execute(f"EXPLAIN FORMATTED {sql}")
            rows = cur.fetchall()
        text = "\n".join(str(r[0]) for r in rows)
        return text, parse_explain(text), None
    except Exception as e:
        return None, None, f"{type(e).__name__}: {e}"


def _prograph_child(ds: str, qids: list[str], pkg_dir: str, repo_root: str, out_file: Path,
                    warehouse_name: str, catalog: str, schema: str, table_prefix: str, timeout_s: float) -> None:
    from graphbench import warehouse

    cfg = warehouse.workspace_client().config
    token = cfg.authenticate().get("Authorization", "").split(" ", 1)[-1]
    script = f"""
import json, os, sys, time
sys.path.insert(0, {pkg_dir!r})
sys.path.insert(0, {repo_root!r})
from graphbench import spec, warehouse
from graphbench.adapters.prograph_warehouse import PrographWarehouse, build_mapping, ensure_prograph
from graphbench.adapters.ontop_warehouse import resolve_table_names

ad = PrographWarehouse()
ad.setup({ds!r})
out = []
for qid in {qids!r}:
    q = spec.query(qid)
    rec = {{"query_id": qid}}
    t0 = time.perf_counter()
    try:
        sql = ad.engine.to_sql(q["cypher"], language="cypher")
        rec["translate_ms"] = round((time.perf_counter() - t0) * 1000, 2)
        rec["sql"] = sql
        rec["sql_chars"] = len(sql)
        w0 = time.time()
        with ad.conn.cursor() as cur:
            cur.execute("EXPLAIN FORMATTED " + sql)
            rec["explain_text"] = "\\n".join(str(r[0]) for r in cur.fetchall())
        w1 = time.time()
        t1 = time.perf_counter()
        rows = ad.engine.execute(q["cypher"], language="cypher", return_type="list")
        w2 = time.time()
        rec["e2e_ms"] = round((time.perf_counter() - t1) * 1000, 2)
        rec["rows"] = len(rows)
        rec["window"] = [w1, w2]
        rec["status"] = "ok"
    except Exception as e:
        rec["status"] = "error"
        rec["error"] = f"{{type(e).__name__}}: {{e}}"
    out.append(rec)
ad.teardown()
open({str(out_file)!r}, "w").write(json.dumps(out))
"""
    env = dict(
        os.environ,
        PYTHONPATH=pkg_dir + os.pathsep + repo_root,
        GRAPHBENCH_PKG_DIR=pkg_dir,
        DATABRICKS_HOST=cfg.host,
        DATABRICKS_TOKEN=token,
        GRAPHBENCH_WAREHOUSE_NAME=warehouse_name,
        GRAPHBENCH_CATALOG=catalog,
        GRAPHBENCH_SCHEMA=schema,
        GRAPHBENCH_TABLE_PREFIX=table_prefix,
        GRAPHBENCH_TIMEOUT_S=str(timeout_s),
        RELATE_TELEMETRY="off",
    )
    subprocess.run([sys.executable, "-c", script], env=env, check=True)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", default="s15m")
    ap.add_argument("--warehouse-name", default="Serverless Starter Warehouse")
    ap.add_argument("--catalog", default="messer_sandbox_catalog")
    ap.add_argument("--schema", default="graph_bench")
    ap.add_argument("--volume", default="bench")
    ap.add_argument("--table-prefix", default="spark_")
    ap.add_argument("--timeout-s", type=float, default=600.0)
    ap.add_argument("--repo-root", required=True)
    a = ap.parse_args()

    os.environ.update(
        RELATE_TELEMETRY="off",
        GRAPHBENCH_CATALOG=a.catalog,
        GRAPHBENCH_SCHEMA=a.schema,
        GRAPHBENCH_VOLUME=f"/Volumes/{a.catalog}/{a.schema}/{a.volume}",
        GRAPHBENCH_TABLE_PREFIX=a.table_prefix,
        GRAPHBENCH_WAREHOUSE_NAME=a.warehouse_name,
        GRAPHBENCH_TIMEOUT_S=str(a.timeout_s),
        GRAPHBENCH_LOG_SQL="1",
    )
    sys.path.insert(0, a.repo_root)

    from graphbench import results, spec, warehouse
    from graphbench.adapters.gsql2rsql_warehouse import Gsql2rsqlWarehouse
    from graphbench.adapters.ontop_warehouse import OntopWarehouse, resolve_table_names

    nodes_t, edges_t = resolve_table_names(a.catalog, a.schema, a.dataset)
    print(f"plan_compare dataset={a.dataset} tables=({nodes_t}, {edges_t})", flush=True)
    qids = spec.query_ids()
    wh_desc = warehouse.descriptor()
    report: dict = {"dataset": a.dataset, "warehouse": wh_desc, "engines": {}}

    # 1. Ontop 5.5.0
    print("=== plan_compare: ontop_warehouse ===", flush=True)
    ontop = OntopWarehouse()
    ontop.setup(a.dataset)
    conn_ex = warehouse.connect()
    with conn_ex.cursor() as cur:
        cur.execute(f"USE CATALOG {a.catalog}")
        cur.execute(f"USE SCHEMA {a.schema}")
    ontop_recs = {}
    ontop_windows = []
    ontop_qids = []
    for qid in qids:
        q = spec.query(qid)
        try:
            w0 = time.time()
            res = ontop.run(q)
            w1 = time.time()
            sql = res.extra.get("sql", "")
            ex_text, ex_parsed, ex_err = _run_explain(conn_ex, sql)
            ontop_recs[qid] = {
                "status": "ok", "rows": len(res.rows), "e2e_ms": round(res.e2e_ms, 2),
                "translate_ms": res.translate_ms, "sql_chars": len(sql), "sql": sql,
                "client_window": [round(w0, 3), round(w1, 3)],
                "explain_summary": ex_parsed, "explain_text": ex_text, "explain_error": ex_err,
            }
            ontop_windows.append((w0, w1))
            ontop_qids.append(qid)
        except Exception as e:
            ontop_recs[qid] = {"status": "unsupported" if "Unsupported" in type(e).__name__ else "error",
                               "error": f"{type(e).__name__}: {e}"}
    ontop.teardown()
    if ontop_windows:
        srv_list = warehouse.server_times(ontop_windows, wait_s=45.0, client_app_substr=ontop.client_application)
        for qid, srv in zip(ontop_qids, srv_list):
            ontop_recs[qid]["server_metrics"] = srv
    report["engines"]["ontop_warehouse"] = ontop_recs

    # 2. gsql2rsql 0.12.2
    print("=== plan_compare: gsql2rsql_warehouse ===", flush=True)
    gsql = Gsql2rsqlWarehouse()
    gsql.setup(a.dataset)
    gsql_recs = {}
    gsql_windows = []
    gsql_qids = []
    for qid in qids:
        q = spec.query(qid)
        t0 = time.perf_counter()
        try:
            sql = gsql.ctx.transpile(q["cypher"])
            tr_ms = round((time.perf_counter() - t0) * 1000, 2)
        except Exception as e:
            gsql_recs[qid] = {"status": "translate_error", "error": f"{type(e).__name__}: {e}"}
            continue
        ex_text, ex_parsed, ex_err = _run_explain(conn_ex, sql)
        w0 = time.time()
        t1 = time.perf_counter()
        try:
            with gsql.conn.cursor() as cur:
                cur.execute(sql)
                raw = cur.fetchall()
            w1 = time.time()
            gsql_recs[qid] = {
                "status": "ok", "rows": len(raw), "e2e_ms": round((time.perf_counter() - t1) * 1000, 2),
                "translate_ms": tr_ms, "sql_chars": len(sql), "sql": sql,
                "client_window": [round(w0, 3), round(w1, 3)],
                "explain_summary": ex_parsed, "explain_text": ex_text, "explain_error": ex_err,
            }
            gsql_windows.append((w0, w1))
            gsql_qids.append(qid)
        except Exception as e:
            gsql_recs[qid] = {"status": "error", "error": f"{type(e).__name__}: {e}",
                              "sql_chars": len(sql), "sql": sql, "explain_summary": ex_parsed, "explain_text": ex_text}
    gsql.teardown()
    conn_ex.close()
    if gsql_windows:
        srv_list = warehouse.server_times(gsql_windows, wait_s=45.0, client_app_substr="SQL Connector for Python")
        for qid, srv in zip(gsql_qids, srv_list):
            gsql_recs[qid]["server_metrics"] = srv
    report["engines"]["gsql2rsql_warehouse"] = gsql_recs

    # 3. prograph 1.5.0 (isolated child with pyarrow >= 20)
    print("=== plan_compare: prograph_warehouse ===", flush=True)
    pkgs = tempfile.mkdtemp(prefix="graphbench_prograph_")
    subprocess.run([sys.executable, "-m", "pip", "install", "--quiet", "--target", pkgs, "--no-deps",
                    "--ignore-requires-python", "pyarrow>=20,<24", "prograph==1.5.0"], check=True)
    pg_out = Path(tempfile.mkdtemp(prefix="graphbench_pg_out_")) / "prograph.json"
    _prograph_child(a.dataset, qids, pkgs, a.repo_root, pg_out, a.warehouse_name, a.catalog, a.schema, a.table_prefix, a.timeout_s)
    pg_raw = json.loads(pg_out.read_text())
    pg_recs = {}
    pg_windows = []
    pg_qids = []
    for item in pg_raw:
        qid = item["query_id"]
        if item["status"] == "ok":
            ex_text = item.get("explain_text")
            pg_recs[qid] = {
                "status": "ok", "rows": item["rows"], "e2e_ms": item["e2e_ms"],
                "translate_ms": item["translate_ms"], "sql_chars": item["sql_chars"], "sql": item["sql"],
                "client_window": [round(x, 3) for x in item["window"]],
                "explain_summary": parse_explain(ex_text) if ex_text else None,
                "explain_text": ex_text,
            }
            pg_windows.append(tuple(item["window"]))
            pg_qids.append(qid)
        else:
            pg_recs[qid] = {"status": item["status"], "error": item.get("error")}
    if pg_windows:
        srv_list = warehouse.server_times(pg_windows, wait_s=45.0, client_app_substr="SQL Connector for Python")
        for qid, srv in zip(pg_qids, srv_list):
            pg_recs[qid]["server_metrics"] = srv
    report["engines"]["prograph_warehouse"] = pg_recs

    scrubbed = results.scrub(report)
    out_vol = Path(f"/Volumes/{a.catalog}/{a.schema}/{a.volume}/results_sparql/plan_compare_{a.dataset}.json")
    out_vol.parent.mkdir(parents=True, exist_ok=True)
    out_vol.write_text(json.dumps(scrubbed, indent=2))
    print(f"WROTE_PLAN_COMPARE {out_vol}", flush=True)


if __name__ == "__main__":
    main()
