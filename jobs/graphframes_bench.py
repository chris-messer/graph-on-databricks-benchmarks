"""Databricks classic Spark job: run the analysis-track benchmark with GraphFrames on a job cluster.

Executes GraphFrames algorithms against <catalog>.<schema>.spark_{nodes,edges}_<ds>, performs
correctness checks (NetworkX analysis_expected.json where present, analysis_sparksql_reference for
1.5M-5M WCC/triangles, Spark SQL Bellman optimality certificate for BFS, 3-way join for triangles,
and WCC cut-edge invariants), writes every row to <catalog>.<schema>.analysis_results_graphframes and
to JSONL on the UC volume, and cleans up temporary checkpoint files.

If a dataset hits OOM or algorithm timeout at consecutive sizes (or configured stop policy), remaining
datasets can be recorded as status="skipped" / reported_status="not_run_oom" or handled by the ladder
runner.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import threading
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path


def _classify_spark_error(exc: BaseException, timed_out: bool) -> str:
    if timed_out:
        return "timeout"
    msg = f"{type(exc).__name__}: {exc}".lower()
    oom_markers = (
        "outofmemoryerror",
        "java heap space",
        "gc overhead limit exceeded",
        "sparkoutofmemoryerror",
        "executorlostfailure",
        "unable to acquire",
        "direct buffer memory",
        "memoryerror",
        "container killed by yarn",
        "killed",
        "exceeded memory",
        "no space left on device",
        "py4jnetworkerror",
        "answer from java side is empty",
        "sparkcontext was shut down",
        "connection refused",
        "broken pipe",
    )
    if any(m in msg for m in oom_markers):
        return "oom"
    if "timeout" in msg or "cancelled" in msg or "canceled" in msg:
        return "timeout"
    return "error"


def _spark_stopped(spark) -> bool:
    try:
        return bool(spark._jsc.sc().isStopped())
    except Exception:
        return True


def _load_expected_from_volume(volume_root: str, dataset_root: str, dataset: str) -> dict:
    p = Path(volume_root) / dataset_root / dataset / "analysis_expected.json"
    if not p.exists():
        return {}
    try:
        return json.loads(p.read_text()).get("algorithms", {})
    except Exception:
        return {}


def _load_sparksql_ref(spark, ref_table: str, dataset: str) -> dict[str, dict]:
    try:
        rows = (
            spark.table(ref_table)
            .where(f"dataset = '{dataset}'")
            .select("algorithm", "summary_json")
            .collect()
        )
        return {r["algorithm"]: {"summary": json.loads(r["summary_json"])} for r in rows}
    except Exception:
        return {}


def _write_rows(spark, table_name: str, jsonl_path: str | None, rows: list[dict], run_tag: str,
                local_jsonl: str | None = None) -> None:
    if not rows:
        return
    if local_jsonl:
        lp = Path(local_jsonl)
        lp.parent.mkdir(parents=True, exist_ok=True)
        with open(lp, "a") as fh:
            for r in rows:
                fh.write(json.dumps(r, default=str) + "\n")
    if jsonl_path:
        p = Path(jsonl_path)
        p.parent.mkdir(parents=True, exist_ok=True)
        if local_jsonl and Path(local_jsonl).exists():
            # UC Volume FUSE does not always allow POSIX append ("a"); write whole file cleanly.
            with open(local_jsonl, "rb") as src_f, open(p, "wb") as dst_f:
                shutil.copyfileobj(src_f, dst_f)
        else:
            with open(p, "w") as fh:
                for r in rows:
                    fh.write(json.dumps(r, default=str) + "\n")
    if table_name and not _spark_stopped(spark):
        try:
            from pyspark.sql import types as T

            now_ts = datetime.now(timezone.utc).replace(tzinfo=None)
            records = [
                (
                    r["run_id"],
                    run_tag,
                    r["engine"],
                    r["dataset"],
                    int((r.get("scale") or {}).get("nodes") or 0),
                    r["phase"],
                    r.get("query_id"),
                    int(r["run_index"]) if r.get("run_index") is not None else None,
                    r["status"],
                    r.get("reported_status") or r["status"],
                    r.get("correct"),
                    r.get("correctness_flag"),
                    r.get("correctness_basis"),
                    float(r["e2e_ms"]) if r.get("e2e_ms") is not None else None,
                    json.dumps(r, default=str),
                    now_ts,
                )
                for r in rows
            ]
            schema = T.StructType([
                T.StructField("run_id", T.StringType(), True),
                T.StructField("run_tag", T.StringType(), True),
                T.StructField("engine", T.StringType(), True),
                T.StructField("dataset", T.StringType(), True),
                T.StructField("nodes", T.LongType(), True),
                T.StructField("phase", T.StringType(), True),
                T.StructField("query_id", T.StringType(), True),
                T.StructField("run_index", T.IntegerType(), True),
                T.StructField("status", T.StringType(), True),
                T.StructField("reported_status", T.StringType(), True),
                T.StructField("correct", T.BooleanType(), True),
                T.StructField("correctness_flag", T.StringType(), True),
                T.StructField("correctness_basis", T.StringType(), True),
                T.StructField("e2e_ms", T.DoubleType(), True),
                T.StructField("row_json", T.StringType(), True),
                T.StructField("written_at", T.TimestampType(), True),
            ])
            df = spark.createDataFrame(records, schema)
            df.write.mode("append").saveAsTable(table_name)
        except Exception as delta_err:
            print(f"WARN delta write skipped ({type(delta_err).__name__}: {delta_err})", flush=True)


def _record_not_run(
    adapter,
    spark,
    out_table: str,
    out_jsonl: str | None,
    run_id: str,
    run_tag: str,
    spec_version: str,
    dataset: str,
    algos: list[dict],
    scale: dict,
    reason: str,
    reported_status: str = "not_run_oom",
    local_jsonl: str | None = None,
) -> None:
    from graphbench import results

    comp = adapter.compute()
    client = {"location": "classic_spark_job", **{k: comp[k] for k in ("cluster_size", "num_workers", "node_type_id") if k in comp}}
    ctx = dict(
        run_id=run_id,
        spec_version=spec_version,
        engine=adapter.name,
        engine_version=adapter.version(),
        dataset=dataset,
        scale=scale,
        compute=comp,
        client=client,
        track="analysis",
        reported_status=reported_status,
        reported_reason=reason,
    )
    rows = [
        results.base_row(
            **ctx,
            phase="setup",
            status="skipped",
            error=reason,
            metrics={"track": "analysis", "not_run_reason": reason},
        )
    ]
    for a in algos:
        aid = a["id"]
        ok, sup_reason = adapter.supports(a)
        rows.append(
            results.base_row(
                **ctx,
                phase="query",
                query_id=aid,
                query_category=a.get("category"),
                known_issue=adapter.known_issues.get(aid),
                status="unsupported" if not ok else "skipped",
                reported_status="unsupported" if not ok else reported_status,
                reported_reason=sup_reason if not ok else reason,
                error=sup_reason if not ok else reason,
                metrics={"track": "analysis", "not_run_reason": reason},
            )
        )
    _write_rows(spark, out_table, out_jsonl, rows, run_tag, local_jsonl=local_jsonl)


def main(argv=None) -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--datasets", required=True, help="comma-separated, smallest first")
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--schema", default="graph_bench")
    ap.add_argument("--volume", default="bench")
    ap.add_argument("--dataset-root", default="datasets_spark")
    ap.add_argument("--table-prefix", default="spark_")
    ap.add_argument("--repo-root", required=True)
    ap.add_argument("--cluster-size", required=True, help="e.g. 2w, 4w, 8w")
    ap.add_argument("--num-workers", type=int, required=True)
    ap.add_argument("--node-type", default="r6i.xlarge")
    ap.add_argument("--worker-cores", type=int, default=4)
    ap.add_argument("--worker-mem-mb", type=int, default=32768)
    ap.add_argument("--algorithms", default="", help="comma-separated subset (default: all)")
    ap.add_argument("--runs", type=int, default=1)
    ap.add_argument("--timeout-s", type=float, default=None, help="override per-algorithm timeout seconds")
    ap.add_argument("--run-tag", default="classic_v1")
    ap.add_argument("--run-id", default=None)
    ap.add_argument("--output-table", default=None)
    ap.add_argument("--output-jsonl", default=None)
    ap.add_argument("--wcc-algorithm", default="two_phase")
    ap.add_argument("--sp-algorithm", default="graphx")
    ap.add_argument("--partitions", type=int, default=0, help="shuffle/graph partitions (default: 2 * worker_cores)")
    ap.add_argument("--use-local-checkpoints", action="store_true")
    ap.add_argument("--pr-max-iter", type=int, default=30, help="fixed maxIter for PageRank (0 to use tol)")
    ap.add_argument("--consecutive-failures-stop", type=int, default=2,
                    help="stop cluster ladder after this many consecutive datasets with OOM/timeout")
    ap.add_argument("--stop-on-setup-oom", action="store_true", default=True)
    a = ap.parse_args(argv)

    sys.path.insert(0, a.repo_root)
    os.environ.setdefault("RELATE_TELEMETRY", "off")
    os.environ["GRAPHBENCH_CATALOG"] = a.catalog
    os.environ["GRAPHBENCH_SCHEMA"] = a.schema

    from pyspark.sql import SparkSession

    from graphbench import compute, results
    from graphbench.analysis import spec as analysis_spec
    from graphbench.analysis import verify
    from graphbench.analysis.graphframes_adapter import (
        GraphFramesAnalysisClassic,
        crosscheck_bfs_bellman,
        crosscheck_triangles_sql,
        crosscheck_wcc_invariants,
    )

    spark = SparkSession.builder.getOrCreate()
    vol_root = f"/Volumes/{a.catalog}/{a.schema}/{a.volume}"
    run_id = a.run_id or (
        datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + f"-graphframes-{a.cluster_size}"
    )
    ckpt_dir = f"{vol_root}/_gf_checkpoints/{run_id}"
    if not a.use_local_checkpoints:
        spark_ckpt = f"dbfs:{ckpt_dir}" if ckpt_dir.startswith("/Volumes/") else ckpt_dir
        spark.sparkContext.setCheckpointDir(spark_ckpt)

    out_table = a.output_table or f"{a.catalog}.{a.schema}.analysis_results_graphframes"
    spark.sql(
        f"""CREATE TABLE IF NOT EXISTS {out_table} (
            run_id STRING, run_tag STRING, engine STRING, dataset STRING, nodes BIGINT,
            phase STRING, query_id STRING, run_index INT, status STRING, reported_status STRING,
            correct BOOLEAN, correctness_flag STRING, correctness_basis STRING, e2e_ms DOUBLE,
            row_json STRING, written_at TIMESTAMP
        )"""
    )
    out_jsonl = a.output_jsonl or f"{vol_root}/results_graphframes/graphframes_{a.cluster_size}_{run_id}.jsonl"
    local_jsonl = f"/tmp/gf_results_{run_id}.jsonl"
    ref_table = f"{a.catalog}.{a.schema}.analysis_sparksql_reference"

    partitions = int(a.partitions) if a.partitions > 0 else int(2 * a.num_workers * a.worker_cores)
    cluster_meta = {
        "cluster_size": a.cluster_size,
        "num_workers": int(a.num_workers),
        "node_type_id": a.node_type,
        "driver_node_type_id": a.node_type,
        "worker_cores": int(a.num_workers * a.worker_cores),
        "worker_memory_mb": int(a.num_workers * a.worker_mem_mb),
        "driver_memory_mb": int(a.worker_mem_mb),
        "shuffle_partitions": partitions,
        "checkpoint_mode": "local" if a.use_local_checkpoints else "uc_volume",
        "checkpoint_interval": 2,
    }
    extra_params = {
        "gf_wcc_algorithm": a.wcc_algorithm,
        "gf_sp_algorithm": a.sp_algorithm,
        "gf_use_local_checkpoints": bool(a.use_local_checkpoints),
        "gf_partitions": partitions,
    }
    if a.pr_max_iter is not None and a.pr_max_iter > 0:
        extra_params["gf_use_tol"] = False
        extra_params["max_iter"] = int(a.pr_max_iter)

    adapter = GraphFramesAnalysisClassic(
        catalog=a.catalog,
        schema=a.schema,
        table_prefix=a.table_prefix,
        spark=spark,
        cluster_meta=cluster_meta,
        extra_params=extra_params,
    )

    s_cfg = analysis_spec.load()
    spec_version = s_cfg["spec_version"]
    algo_ids = [x for x in a.algorithms.split(",") if x] if a.algorithms else analysis_spec.algorithm_ids()
    algos = [analysis_spec.algorithm(aid) for aid in algo_ids]
    datasets = [d for d in a.datasets.split(",") if d]

    consecutive_bad = 0
    stop_reason: str | None = None

    for ds in datasets:
        ds_cfg = analysis_spec.dataset(ds)
        scale = {
            "clusters": int(ds_cfg["clusters"]),
            "nodes": int(ds_cfg["approx_nodes"]),
            "edges": int(ds_cfg["approx_edges"]),
            "build": "databricks_jobs",
        }
        if stop_reason is not None:
            rep = "not_run_oom" if "oom" in stop_reason.lower() else "skipped"
            _record_not_run(
                adapter, spark, out_table, out_jsonl, run_id, a.run_tag, spec_version, ds, algos,
                {**scale, "approx": True}, stop_reason, reported_status=rep, local_jsonl=local_jsonl,
            )
            print(f"SKIP_LADDER {ds}: {stop_reason}", flush=True)
            continue

        comp = adapter.compute()
        client = {
            "location": "classic_spark_job",
            **{k: comp[k] for k in ("cluster_size", "num_workers", "node_type_id") if k in comp},
        }
        ctx = dict(
            run_id=run_id,
            spec_version=spec_version,
            engine=adapter.name,
            engine_version=adapter.version(),
            dataset=ds,
            scale=scale,
            compute=comp,
            client=client,
            track="analysis",
        )

        # ---- Setup
        t0 = time.perf_counter()
        setup_error = None
        setup_metrics = {}
        try:
            setup_metrics = adapter.setup(ds)
            scale["nodes"] = setup_metrics["nodes"]
            scale["edges"] = setup_metrics["edges"]
        except Exception as e:
            setup_error = f"{type(e).__name__}: {e}"[:2000]
            traceback.print_exc()
        setup_ms = round((time.perf_counter() - t0) * 1000, 1)
        st_status = "ok" if setup_error is None else _classify_spark_error(Exception(setup_error), False)
        setup_row = results.base_row(
            **ctx,
            phase="setup",
            status=st_status,
            reported_status=st_status,
            reported_reason=None,
            error=setup_error,
            rows=scale["nodes"] if setup_error is None else None,
            e2e_ms=setup_ms,
            engine_ms=setup_metrics.get("load_ms"),
            metrics=setup_metrics or {"track": "analysis"},
            peak_rss_mb=compute.peak_rss_mb(),
            rss_mb=compute.current_rss_mb(),
        )
        _write_rows(spark, out_table, out_jsonl, [setup_row], a.run_tag, local_jsonl=local_jsonl)
        print(f"SETUP {ds} ({a.cluster_size}): status={st_status} ms={setup_ms} nodes={scale['nodes']}", flush=True)

        if setup_error is not None:
            fail_rows = []
            for acfg in algos:
                aid = acfg["id"]
                ok, sup_reason = adapter.supports(acfg)
                fst = "unsupported" if not ok else st_status
                fail_rows.append(
                    results.base_row(
                        **ctx,
                        phase="query",
                        query_id=aid,
                        query_category=acfg.get("category"),
                        known_issue=adapter.known_issues.get(aid),
                        status=fst,
                        reported_status=fst,
                        error=sup_reason if not ok else f"setup failed: {setup_error}",
                        metrics={"track": "analysis"},
                    )
                )
            _write_rows(spark, out_table, out_jsonl, fail_rows, a.run_tag, local_jsonl=local_jsonl)
            adapter.teardown()
            consecutive_bad += 1
            if st_status == "oom" or consecutive_bad >= a.consecutive_failures_stop:
                stop_reason = f"not run: stopped after {st_status} during setup at {ds} on {a.cluster_size}"
            continue

        expected_nx = _load_expected_from_volume(vol_root, a.dataset_root, ds)
        expected_sql = _load_sparksql_ref(spark, ref_table, ds)
        n_nodes = scale["nodes"]
        ds_bad_statuses: list[str] = []
        sql_tri_cache: int | None = None

        for acfg in algos:
            aid = acfg["id"]
            ok, sup_reason = adapter.supports(acfg)
            if not ok:
                row = results.base_row(
                    **ctx,
                    phase="query",
                    query_id=aid,
                    query_category=acfg.get("category"),
                    known_issue=adapter.known_issues.get(aid),
                    status="unsupported",
                    reported_status="unsupported",
                    reported_reason=sup_reason,
                    error=sup_reason,
                    metrics={"track": "analysis"},
                )
                _write_rows(spark, out_table, out_jsonl, [row], a.run_tag, local_jsonl=local_jsonl)
                print(f"ALGO {ds} {aid}: unsupported", flush=True)
                continue

            if _spark_stopped(spark):
                ds_bad_statuses.append("oom")
                row = results.base_row(
                    **ctx,
                    phase="query",
                    query_id=aid,
                    query_category=acfg.get("category"),
                    known_issue=adapter.known_issues.get(aid),
                    run_index=0,
                    run_kind="cold",
                    status="oom",
                    reported_status="oom",
                    error="SparkContext stopped after prior OOM",
                    metrics={"track": "analysis"},
                )
                _write_rows(spark, out_table, out_jsonl, [row], a.run_tag, local_jsonl=local_jsonl)
                print(f"ALGO {ds} {aid}: oom (SparkContext stopped)", flush=True)
                continue

            per_timeout = analysis_spec.timeout_for(aid, nodes=n_nodes, override_s=a.timeout_s)
            for run_idx in range(a.runs):
                kind = "cold" if run_idx == 0 else "warm"
                grp_id = f"gf-{ds}-{aid}-{run_idx}-{int(time.time())}"
                timed_out = threading.Event()
                done_evt = threading.Event()

                def _watchdog():
                    if not done_evt.wait(per_timeout):
                        timed_out.set()
                        while not done_evt.is_set():
                            try:
                                spark.sparkContext.cancelJobGroup(grp_id)
                            except Exception:
                                pass
                            if done_evt.wait(2.0):
                                break

                spark.sparkContext.setJobGroup(grp_id, f"{ds} {aid} run {run_idx}", interruptOnCancel=True)
                timer = threading.Thread(target=_watchdog, daemon=True)
                timer.start()
                w0 = time.perf_counter()
                try:
                    res = adapter.run_analysis(acfg)
                    err = None
                    st = "ok"
                except Exception as e:
                    res = None
                    st = _classify_spark_error(e, timed_out.is_set())
                    err = (f"timeout after {per_timeout:.0f}s: {e}" if timed_out.is_set() else f"{type(e).__name__}: {e}")[:2000]
                    traceback.print_exc()
                finally:
                    done_evt.set()
                    timer.join(timeout=1.0)
                    try:
                        spark.sparkContext.clearJobGroup()
                    except Exception:
                        pass

                if st != "ok":
                    ds_bad_statuses.append(st)
                    adapter.release_last()
                    row = results.base_row(
                        **ctx,
                        phase="query",
                        query_id=aid,
                        query_category=acfg.get("category"),
                        known_issue=adapter.known_issues.get(aid),
                        run_index=run_idx,
                        run_kind=kind,
                        status=st,
                        reported_status=st,
                        error=err,
                        e2e_ms=round((time.perf_counter() - w0) * 1000, 1),
                        peak_rss_mb=compute.peak_rss_mb(),
                        rss_mb=compute.current_rss_mb(),
                        metrics={"track": "analysis"},
                    )
                    _write_rows(spark, out_table, out_jsonl, [row], a.run_tag, local_jsonl=local_jsonl)
                    print(f"ALGO {ds} {aid} run {run_idx}: {st} ({err[:160]})", flush=True)
                    break

                # ---- Correctness cross-checks (outside algorithm timer)
                summ = res.summary
                rhash = verify.summary_hash(aid, summ)
                correct = None
                cflag = "unverified"
                cbasis = "unverified"
                cdetail: dict = {"oracle": "unverified"}

                try:
                    if aid in expected_nx:
                        correct, cflag, cdetail = verify.compare_summary(aid, summ, expected_nx[aid], acfg)
                        cbasis = "networkx_reference"
                        if aid == "bfs_shortest_paths" and adapter.last_output_df is not None:
                            bchk = crosscheck_bfs_bellman(
                                adapter.last_output_df, adapter.e_di, list((acfg.get("parameters") or {}).get("sources") or [])
                            )
                            cdetail.update(bchk)
                        elif aid == "wcc" and adapter.last_output_df is not None:
                            ichk = crosscheck_wcc_invariants(
                                adapter.last_output_df, adapter.e_un, n_nodes, int(summ.get("isolated_vertices", 0))
                            )
                            cdetail.update(ichk)
                    elif aid == "bfs_shortest_paths" and adapter.last_output_df is not None:
                        bchk = crosscheck_bfs_bellman(
                            adapter.last_output_df, adapter.e_di, list((acfg.get("parameters") or {}).get("sources") or [])
                        )
                        correct = bool(bchk["bellman_certificate_ok"])
                        cflag = "correct" if correct else "silent_wrong_answer"
                        cbasis = "spark_sql_crosscheck"
                        cdetail = {"oracle": "spark_sql_bellman_iff", **{k: v for k, v in bchk.items() if k != "bellman_certificate_ok"}}
                    elif aid == "wcc":
                        ichk = (
                            crosscheck_wcc_invariants(
                                adapter.last_output_df, adapter.e_un, n_nodes, int(summ.get("isolated_vertices", 0))
                            )
                            if adapter.last_output_df is not None
                            else {}
                        )
                        if "wcc" in expected_sql:
                            correct, cflag, cdetail = verify.compare_summary("wcc", summ, expected_sql["wcc"], acfg)
                            cbasis = "spark_sql_crosscheck"
                            cdetail["oracle"] = "spark_sql"
                            cdetail.update(ichk)
                        else:
                            correct = None if ichk.get("sql_invariants_ok") else False
                            cflag = "unverified" if ichk.get("sql_invariants_ok") else "silent_wrong_answer"
                            cbasis = "unverified"
                            cdetail = {"oracle": "spark_sql_invariants_only", **ichk}
                    elif aid == "triangle_count":
                        if "triangle_count" in expected_sql:
                            correct, cflag, cdetail = verify.compare_summary(
                                "triangle_count", summ, expected_sql["triangle_count"], acfg
                            )
                            cbasis = "spark_sql_crosscheck"
                            cdetail["oracle"] = "spark_sql"
                            sql_tri_cache = int(expected_sql["triangle_count"]["summary"].get("total_triangles", 0))
                        else:
                            if sql_tri_cache is None:
                                sql_tri_cache = crosscheck_triangles_sql(adapter.e_un)
                            got_t = int(summ.get("total_triangles", -1))
                            correct = (got_t == sql_tri_cache and int(summ.get("max_vertex_triangles", -1)) == 0
                                       and int(summ.get("vertices_with_triangles", -1)) == 0) if sql_tri_cache == 0 else (got_t == sql_tri_cache)
                            cflag = "correct" if correct else "silent_wrong_answer"
                            cbasis = "spark_sql_crosscheck"
                            cdetail = {"oracle": "spark_sql", "sql_total_triangles": sql_tri_cache, "got_total_triangles": got_t}
                    elif aid == "clustering_coefficient":
                        if "triangle_count" in expected_sql:
                            sql_tri_cache = int(expected_sql["triangle_count"]["summary"].get("total_triangles", 0))
                        elif sql_tri_cache is None:
                            sql_tri_cache = crosscheck_triangles_sql(adapter.e_un)
                        if sql_tri_cache == 0:
                            correct = (float(summ.get("average_clustering", -1.0)) == 0.0 and int(summ.get("nonzero_vertices", -1)) == 0)
                            cflag = "correct" if correct else "silent_wrong_answer"
                            cbasis = "spark_sql_crosscheck"
                            cdetail = {"oracle": "spark_sql_zero_triangles", "sql_total_triangles": 0}
                    elif aid == "pagerank":
                        raw_sum = float(summ.get("raw_rank_sum", 0.0))
                        # GraphFrames PageRank scores sum to N (not 1.0) before L1 normalization.
                        sane = (raw_sum > 0.0) and abs(float(summ.get("normalized_rank_sum", 0.0)) - 1.0) <= 1e-6 and bool(summ.get("top_k"))
                        correct = None if sane else False
                        cflag = "unverified" if sane else "silent_wrong_answer"
                        cbasis = "unverified"
                        cdetail = {"oracle": "unverified", "sanity_checks_ok": sane, "raw_rank_sum": round(raw_sum, 6)}
                except Exception as chk_err:
                    cdetail = {"oracle": "crosscheck_error", "crosscheck_error": f"{type(chk_err).__name__}: {chk_err}"[:400]}
                finally:
                    adapter.release_last()

                row = results.base_row(
                    **ctx,
                    phase="query",
                    query_id=aid,
                    query_category=acfg.get("category"),
                    known_issue=adapter.known_issues.get(aid),
                    run_index=run_idx,
                    run_kind=kind,
                    status="ok",
                    reported_status="ok",
                    rows=res.rows,
                    result_hash=rhash,
                    correct=correct,
                    correctness_flag=cflag,
                    correctness_basis=cbasis,
                    correctness_detail=cdetail,
                    engine_ms=round(res.engine_ms, 3),
                    e2e_ms=round(res.e2e_ms, 3),
                    metrics={"track": "analysis", **res.extra},
                    peak_rss_mb=compute.peak_rss_mb(),
                    rss_mb=compute.current_rss_mb(),
                )
                _write_rows(spark, out_table, out_jsonl, [row], a.run_tag, local_jsonl=local_jsonl)
                print(
                    f"ALGO {ds} {aid} run {run_idx}: ok e2e={res.e2e_ms:.1f}ms flag={cflag} basis={cbasis}",
                    flush=True,
                )

        adapter.teardown()
        # Update consecutive failure counter for the cluster-size stopping rule
        hard_fails = [s for s in ds_bad_statuses if s in ("oom", "timeout")]
        if _spark_stopped(spark):
            stop_reason = f"not run: SparkContext stopped after OOM at {ds} on {a.cluster_size}"
        elif hard_fails:
            consecutive_bad += 1
            if consecutive_bad >= a.consecutive_failures_stop:
                stop_reason = (
                    f"not run: stopped scaling {a.cluster_size} after {consecutive_bad} consecutive sizes "
                    f"hit OOM/timeout (latest {ds}: {', '.join(sorted(set(hard_fails)))})"
                )
        else:
            consecutive_bad = 0

    if not a.use_local_checkpoints:
        shutil.rmtree(ckpt_dir, ignore_errors=True)
    print(f"GRAPHFRAMES_JOB_DONE run_id={run_id} out_jsonl={out_jsonl}", flush=True)


if __name__ == "__main__":
    main()
