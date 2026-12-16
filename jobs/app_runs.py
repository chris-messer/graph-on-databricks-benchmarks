"""Databricks job task: run the benchmark ladder on one benchmark-runner app (one task per app compute size).

1. Check the app exists at the expected compute size.
2. Create the results table <catalog>.<schema>.app_bench_results if needed and let the app's service principal
   write to it (the app persists every row itself, graphbench/app_results.py).
3. Start the app compute, deploy the current source from the bundle's workspace files, wait until it runs.
4. Write the ladder request to {volume}/app_runs/triggers/<app>.json. The app polls that file and runs the whole
   ladder in the background (graphbench/app_ladder.py); a job task cannot call the app's HTTP API, because the
   Apps proxy does not accept the task's runtime credential.
5. Poll the app's status and progress files in the volume until the ladder finishes. If the app container
   restarts, the app resumes from the same trigger; if the platform leaves the compute stopped, start it again.
6. Remove the trigger and stop the app, whatever happened.
"""
from __future__ import annotations

import argparse
import io
import json
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone


def _log(msg: str) -> None:
    print(f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] {msg}", flush=True)


def _read_json(w, path: str) -> dict | None:
    try:
        return json.loads(w.files.download(path).contents.read())
    except Exception:
        return None


def _age_s(iso: str | None) -> float:
    if not iso:
        return float("inf")
    t = datetime.strptime(iso.rstrip("Z")[:26], "%Y-%m-%dT%H:%M:%S.%f").replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - t).total_seconds()


def _state(w, name: str) -> tuple[str, str]:
    a = w.apps.get(name)
    cs = a.compute_status.state.value if a.compute_status and a.compute_status.state else "?"
    ast = a.app_status.state.value if a.app_status and a.app_status.state else "?"
    return cs, ast


def _wait_running(w, name: str, timeout_s: float = 1800) -> None:
    t0 = time.time()
    while time.time() - t0 < timeout_s:
        cs, ast = _state(w, name)
        if cs == "ACTIVE" and ast == "RUNNING":
            return
        time.sleep(15)
    raise TimeoutError(f"app did not reach RUNNING within {timeout_s:.0f} s (compute {cs}, app {ast})")


def _retry_busy(fn, what: str, timeout_s: float = 1800):
    """Starting an app redeploys its last deployment, and deploy/stop are refused until that finishes."""
    t0 = time.time()
    while True:
        try:
            return fn()
        except Exception as e:
            if "deployment in progress" not in str(e) or time.time() - t0 > timeout_s:
                raise
            _log(f"{what}: a deployment is still in progress; retrying in 30 s")
            time.sleep(30)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--app-name", required=True)
    ap.add_argument("--compute-size", required=True, choices=("MEDIUM", "LARGE", "XLARGE"))
    ap.add_argument("--source-path", required=True, help="workspace folder holding this app's bundle files")
    ap.add_argument("--app-sizes", default="MEDIUM,LARGE,XLARGE", help="sizes this job run covers; others exit")
    ap.add_argument("--run-tag", required=True)
    ap.add_argument("--datasets", required=True)
    ap.add_argument("--tracks", default="query,analysis")
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--schema", required=True)
    ap.add_argument("--volume", required=True)
    ap.add_argument("--repo-root", required=True)
    ap.add_argument("--dataset-root", default="datasets_spark")
    ap.add_argument("--table-prefix", default="spark_")
    ap.add_argument("--max-hours", type=float, default=11.0)
    ap.add_argument("--stale-min", type=float, default=20.0,
                    help="restart the app compute if it is stopped and the heartbeat is older than this")
    a = ap.parse_args()
    sizes = [s.strip().upper() for s in a.app_sizes.split(",") if s.strip()]
    if a.compute_size not in sizes:
        _log(f"{a.compute_size} not in app_sizes={sizes}; nothing to do")
        return
    sys.path.insert(0, a.repo_root)

    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.apps import AppDeployment, EnvVar
    from pyspark.sql import SparkSession

    from graphbench import app_results

    w = WorkspaceClient()
    spark = SparkSession.builder.getOrCreate()
    vol = f"/Volumes/{a.catalog}/{a.schema}/{a.volume}"
    table = f"{a.catalog}.{a.schema}.{app_results.TABLE_NAME}"
    trigger = f"{vol}/app_runs/triggers/{a.app_name}.json"
    base = f"{vol}/app_runs/{a.run_tag}/{a.compute_size.lower()}"

    app = w.apps.get(a.app_name)
    size = app.compute_size.value if app.compute_size else None
    if size != a.compute_size:
        raise SystemExit(f"app compute size is {size}, expected {a.compute_size}; fix the bundle target first")
    sp = app.service_principal_client_id
    spark.sql(app_results.create_sql(table))
    spark.sql(f"GRANT USE SCHEMA, SELECT ON SCHEMA {a.catalog}.{a.schema} TO `{sp}`")
    spark.sql(f"GRANT MODIFY ON TABLE {table} TO `{sp}`")
    _log("results table ready; app service principal can write it")

    finished = False
    try:
        try:
            w.files.delete(trigger)
        except Exception:
            pass
        cs, _ = _state(w, a.app_name)
        if cs != "ACTIVE":
            _log(f"starting app compute (was {cs})")
            w.apps.start(a.app_name).result(timeout=timedelta(minutes=30))
        _log("deploying current source")
        # the same command and environment as resources/app.yml; the warehouse comes from the app's resource
        env = {"RELATE_TELEMETRY": "off", "GRAPHBENCH_VOLUME": vol, "GRAPHBENCH_CATALOG": a.catalog,
               "GRAPHBENCH_SCHEMA": a.schema, "GRAPHBENCH_APP_COMPUTE_SIZE": a.compute_size,
               "GRAPHBENCH_RUN_TAG": {"MEDIUM": "none", "LARGE": "large", "XLARGE": "xl"}[a.compute_size],
               "GRAPHBENCH_DATASET_ROOT": a.dataset_root,
               "GRAPHBENCH_TABLE_PREFIX": a.table_prefix}
        env_vars = [EnvVar(name=k, value=v) for k, v in env.items()] + \
            [EnvVar(name="GRAPHBENCH_WAREHOUSE_ID", value_from="sql-warehouse")]
        dep = AppDeployment(source_code_path=a.source_path, env_vars=env_vars,
                            command=["python", "-m", "uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"])
        _retry_busy(lambda: w.apps.deploy(a.app_name, app_deployment=dep).result(timeout=timedelta(minutes=30)),
                    "deploy")
        _wait_running(w, a.app_name)
        nonce = uuid.uuid4().hex[:12]
        req = {"run_tag": a.run_tag, "datasets": [d for d in a.datasets.split(",") if d],
               "tracks": [t for t in a.tracks.split(",") if t], "timeout_s": 300, "watchdog": False}
        w.files.upload(trigger, io.BytesIO(json.dumps({"nonce": nonce, "request": req}).encode()), overwrite=True)
        _log(f"trigger written ({len(req['datasets'])} datasets, tracks {req['tracks']}); waiting for the app")

        t0, last_line, restarts = time.time(), None, 0
        while time.time() - t0 < a.max_hours * 3600:
            time.sleep(60)
            prog = _read_json(w, f"{base}/progress.json") or {}
            st = _read_json(w, f"{base}/status.json") or {}
            if prog.get("finished"):
                finished = True
                _log(f"ladder finished: {len(prog.get('done', {}))} pairs, oom_at={prog.get('oom_at')}, "
                     f"restarts={prog.get('restarts', 0)}")
                break
            line = (f"pairs done {len(prog.get('done', {}))}, current {prog.get('current')}, "
                    f"rows persisted {st.get('rows_persisted')}, pending {st.get('rows_pending')}, "
                    f"errors {st.get('persist_errors') or '-'}")
            if line != last_line:
                _log(line)
                last_line = line
            if st.get("state") == "failed" and st.get("nonce") == nonce:
                _log(f"app reports the ladder failed: {st.get('error')}")
                break
            if _age_s(st.get("heartbeat_at")) > a.stale_min * 60 and time.time() - t0 > a.stale_min * 60:
                cs, ast = _state(w, a.app_name)
                _log(f"no heartbeat for {a.stale_min:.0f}+ min; app compute {cs}, app {ast}")
                if cs == "STOPPED":
                    restarts += 1
                    if restarts > 3:
                        _log("app stopped more than 3 times; giving up")
                        break
                    w.apps.start(a.app_name).result(timeout=timedelta(minutes=30))
                    _log("app compute started again; it resumes from the trigger")
        else:
            _log(f"gave up after {a.max_hours} h")
    finally:
        try:
            w.files.delete(trigger)
        except Exception:
            pass
        try:
            _retry_busy(lambda: w.apps.stop(a.app_name).result(timeout=timedelta(minutes=20)), "stop")
            _log("app stopped")
        except Exception as e:
            _log(f"app stop: {type(e).__name__}: {e}")

    summary = spark.sql(f"""
        SELECT track, engine, dataset, status, count(*) AS n FROM {table}
        WHERE run_tag = '{a.run_tag}' AND app_compute_size = '{a.compute_size}'
        GROUP BY ALL ORDER BY track, engine, dataset, status""").collect()
    for r in summary:
        print(f"SUMMARY {r.track} {r.engine} {r.dataset} {r.status} {r.n}", flush=True)
    if not finished:
        raise SystemExit("ladder did not finish; see the log above and the app's status.json")


if __name__ == "__main__":
    main()
