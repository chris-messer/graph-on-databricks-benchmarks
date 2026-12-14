"""Benchmark-runner Databricks App.

Runs the benchmark spec from inside a Databricks App container:
- in-process engines (relate_databricks_app, networkx_databricks_app) load the dataset into this container;
- warehouse engines (gsql2rsql_warehouse, prograph_warehouse) send SQL from this container to the warehouse,
  so end-to-end times for every engine are measured from the same client.

Each (engine, dataset) pair runs in a child process under a memory watchdog (see graphbench/run.py), so an
out-of-memory load is recorded as status=oom instead of taking the app down. Rows are kept in memory for the
API and written to <volume>/results/<run_id>.jsonl.

API:
  GET  /api/info                 runtime, compute, engines, datasets
  POST /api/runs                 {"engines": [...], "datasets": [...], "queries": [...], "runs": 4, "timeout_s": 300}
  GET  /api/runs/{run_id}?since=N&log_since=M   state, new rows, new log lines
"""
from __future__ import annotations

import importlib.metadata as md
import io
import json
import logging
import os
import sys
import threading
import time
import uuid
from pathlib import Path

os.environ.setdefault("RELATE_TELEMETRY", "off")
os.environ.setdefault("GRAPHBENCH_DATA_DIR", "/tmp/graphbench/data")

from fastapi import FastAPI, HTTPException  # noqa: E402
from pydantic import BaseModel, Field  # noqa: E402

from graphbench import adapters, compute, results, spec  # noqa: E402
from graphbench import run as runner  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("graph-bench-runner")

RESULTS_DIR = Path("/tmp/graphbench/results")
app = FastAPI(title="graph-bench-runner")

RUNS: dict[str, dict] = {}
_RUN_LOCK = threading.Lock()  # one benchmark at a time, so runs do not compete for the container


class RunReq(BaseModel):
    engines: list[str]
    datasets: list[str]
    queries: list[str] = Field(default_factory=list)
    runs: int = Field(default=4, ge=1, le=20)
    timeout_s: float = Field(default=300, gt=0, le=3600)


def _ver(pkg):
    try:
        return md.version(pkg)
    except md.PackageNotFoundError:
        return None


def _upload(run_id: str, path: Path) -> str | None:
    vol = os.environ.get("GRAPHBENCH_VOLUME")
    if not vol or not path.exists():
        return None
    try:
        from graphbench.warehouse import workspace_client

        workspace_client().files.upload(f"{vol}/results/{run_id}.jsonl", io.BytesIO(path.read_bytes()),
                                        overwrite=True)
        return None
    except Exception as e:  # results are still served by the API
        return f"{type(e).__name__}: {e}"


def _execute(run_id: str, req: RunReq) -> None:
    st = RUNS[run_id]
    out = RESULTS_DIR / f"{run_id}.jsonl"
    qids = req.queries or spec.query_ids()

    def logline(msg: str) -> None:
        st["log"].append(msg)
        log.info("[%s] %s", run_id, msg)

    with _RUN_LOCK:
        st["state"] = "running"
        try:
            limit = runner.default_mem_limit_mb()
            st["mem_limit_mb"] = limit
            for d in req.datasets:
                for e in req.engines:
                    logline(f"start {e} on {d}")
                    summary = runner.run_isolated(e, d, qids, req.runs, out, run_id, req.timeout_s, limit, log=logline)
                    st["pairs"].append(summary)
                    logline("PAIR " + json.dumps(summary))
                    st["upload_error"] = _upload(run_id, out)
            st["state"] = "finished"
        except Exception as e:
            log.exception("run failed")
            st["state"], st["error"] = "failed", f"{type(e).__name__}: {e}"
        finally:
            st["finished_at"] = results.now_iso()
            st["upload_error"] = _upload(run_id, out)


@app.on_event("startup")
def _warm():
    # prograph declares Python >=3.12 but runs on the Apps 3.11 runtime; install it in the background now
    def install():
        try:
            from graphbench.adapters.prograph_warehouse import ensure_prograph

            ensure_prograph()
        except Exception:
            log.exception("prograph install failed")

    threading.Thread(target=install, daemon=True).start()


@app.get("/api/info")
def info():
    return {
        "python": sys.version.split()[0],
        "compute": compute.local_descriptor(),
        "engines": list(adapters.REGISTRY),
        "spec_version": spec.load()["spec_version"],
        "datasets": list(spec.load()["datasets"]),
        "packages": {p: _ver(p) for p in ("relate-db", "networkx", "gsql2rsql", "prograph",
                                         "databricks-sql-connector", "databricks-sdk", "pyarrow")},
        "busy": _RUN_LOCK.locked(),
    }


@app.post("/api/runs")
def start(req: RunReq):
    bad = [e for e in req.engines if e not in adapters.REGISTRY]
    bad += [d for d in req.datasets if d not in spec.load()["datasets"]]
    bad += [q for q in req.queries if q not in spec.load()["queries_by_id"]]
    if bad:
        raise HTTPException(400, detail=f"unknown engine/dataset/query: {bad}")
    run_id = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()) + "-app-" + \
        os.environ.get("GRAPHBENCH_APP_COMPUTE_SIZE", "unknown").lower() + "-" + uuid.uuid4().hex[:6]
    RUNS[run_id] = {"run_id": run_id, "state": "queued", "request": req.model_dump(), "pairs": [], "log": [],
                    "started_at": results.now_iso(), "finished_at": None, "error": None}
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    threading.Thread(target=_execute, args=(run_id, req), daemon=True).start()
    return {"run_id": run_id}


@app.get("/api/runs/{run_id}")
def status(run_id: str, since: int = 0, log_since: int = 0):
    st = RUNS.get(run_id)
    if st is None:
        raise HTTPException(404, detail="unknown run_id (the app may have restarted; check the volume)")
    out = RESULTS_DIR / f"{run_id}.jsonl"
    rows = results.read(out) if out.exists() else []
    return {**{k: v for k, v in st.items() if k != "log"}, "rows_total": len(rows), "rows": rows[since:],
            "log": st["log"][log_since:], "log_total": len(st["log"])}


@app.get("/healthz")
def healthz():
    return {"ok": True}
