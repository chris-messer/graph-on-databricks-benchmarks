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
  POST /api/runs                 {"track": "query", "engines": [...], "datasets": [...], "queries": [...], "runs": 4,
                                  "timeout_s": 300, "mem_limit_mb": null}   queries ["-"] = setup and reload only
  GET  /api/runs/{run_id}?since=N&log_since=M   state, new rows, new log lines
  POST /api/ladder               {"run_tag": ..., "datasets": [...]}   the whole ladder (graphbench/app_ladder.py)
  GET  /api/ladder               ladder state

The orchestration job (jobs/app_runs.py) starts the ladder through a trigger file in the volume instead of
POST /api/ladder; ladder rows go to the Delta table app_bench_results as they are written.
"""
from __future__ import annotations

import importlib.metadata as md
import io
import json
import logging
import os
import shutil
import sys
import threading
import time
import uuid
from pathlib import Path

os.environ.setdefault("RELATE_TELEMETRY", "off")
os.environ.setdefault("GRAPHBENCH_DATA_DIR", "/tmp/graphbench/data")

from fastapi import FastAPI, HTTPException  # noqa: E402
from pydantic import BaseModel, Field  # noqa: E402

from graphbench import adapters, app_ladder, compute, datasets, results, spec  # noqa: E402
from graphbench import run as runner  # noqa: E402
from graphbench import analysis as analysis_adapters  # noqa: E402
from graphbench.analysis import run as analysis_runner  # noqa: E402
from graphbench.analysis import spec as analysis_spec  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("graph-bench-runner")

RESULTS_DIR = Path("/tmp/graphbench/results")
app = FastAPI(title="graph-bench-runner")

RUNS: dict[str, dict] = {}
_RUN_LOCK = threading.Lock()  # one benchmark at a time, so runs do not compete for the container


class RunReq(BaseModel):
    track: str = Field(default="query", pattern="^(query|analysis)$")
    engines: list[str]
    datasets: list[str]
    queries: list[str] = Field(default_factory=list)
    runs: int = Field(default=4, ge=1, le=20)
    timeout_s: float = Field(default=300, gt=0, le=3600)
    # None = default watchdog (container limit minus headroom); 0 = no watchdog, to observe a real OOM
    mem_limit_mb: float | None = None
    respect_ceilings: bool = True


class LadderReq(BaseModel):
    run_tag: str = Field(pattern="^[a-z0-9_]+$")
    datasets: list[str]
    tracks: list[str] = Field(default_factory=lambda: ["query", "analysis"])
    query_engines: list[str] = Field(default_factory=lambda: list(app_ladder.QUERY_ENGINES))
    analysis_engines: list[str] = Field(default_factory=lambda: list(app_ladder.ANALYSIS_ENGINES))
    timeout_s: float = Field(default=300, gt=0, le=3600)
    # off by default, as in the earlier app windows: an out-of-memory is the container's own
    watchdog: bool = False


LADDER: dict = {}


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
    if req.track == "analysis":
        qids = [] if req.queries == ["-"] else (req.queries or analysis_spec.algorithm_ids())
    else:
        qids = [] if req.queries == ["-"] else (req.queries or spec.query_ids())

    def logline(msg: str) -> None:
        st["log"].append(msg)
        log.info("[%s] %s", run_id, msg)

    with _RUN_LOCK:
        st["state"] = "running"
        try:
            limit = runner.default_mem_limit_mb() if req.mem_limit_mb is None else (req.mem_limit_mb or None)
            st["mem_limit_mb"] = limit
            for d in req.datasets:
                for e in req.engines:
                    logline(f"start {e} on {d} (track={req.track})")
                    if req.track == "analysis":
                        summary = analysis_runner.run_isolated(
                            e, d, qids, req.runs, out, run_id, req.timeout_s, limit,
                            respect_ceilings=req.respect_ceilings, log=logline,
                        )
                    else:
                        summary = runner.run_isolated(
                            e, d, qids, req.runs, out, run_id, req.timeout_s, limit, log=logline,
                        )
                    st["pairs"].append(summary)
                    logline("PAIR " + json.dumps(summary))
                    st["upload_error"] = _upload(run_id, out)
                shutil.rmtree(datasets.dataset_dir(d), ignore_errors=True)  # container disk is limited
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
    threading.Thread(target=_watch_trigger, daemon=True).start()


def _start_ladder(req: LadderReq, nonce: str | None = None) -> dict:
    """Run the ladder in the background; one at a time, and never beside an /api/runs benchmark."""
    if LADDER.get("state") in ("queued", "running"):
        return LADDER
    LADDER.clear()
    LADDER.update(ladder_id=f"{req.run_tag}-{uuid.uuid4().hex[:6]}", nonce=nonce, state="queued",
                  request=req.model_dump(), pairs=[], log=[], current=None, error=None,
                  started_at=results.now_iso(), finished_at=None)
    st = LADDER
    size = app_ladder.app_size()

    def logline(msg: str) -> None:
        st["log"].append(msg)
        del st["log"][:-500]
        log.info("[ladder] %s", msg)

    def heartbeat():
        while st.get("state") in ("queued", "running"):
            try:
                app_ladder.write_status(req.run_tag, size, st)
            except Exception:
                log.exception("status write failed")
            time.sleep(30)
        app_ladder.write_status(req.run_tag, size, st)

    def body():
        with _RUN_LOCK:
            st["state"] = "running"
            try:
                app_ladder.run_ladder(req.model_dump(), st, logline)
                st["state"] = "finished"
            except Exception as e:
                log.exception("ladder failed")
                st["state"], st["error"] = "failed", f"{type(e).__name__}: {e}"
            finally:
                st["finished_at"] = results.now_iso()

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    threading.Thread(target=body, daemon=True).start()
    threading.Thread(target=heartbeat, daemon=True).start()
    return st


def _watch_trigger():
    """Start (or, after a restart, resume) the ladder the orchestration job asked for in the volume.

    Job tasks cannot call the app's HTTP API (their runtime credential is not an OAuth token the Apps proxy
    accepts), so the job writes app_runs/triggers/<app>.json and this thread polls it.
    """
    app_name = os.environ.get("DATABRICKS_APP_NAME")
    if not app_name or not os.environ.get("GRAPHBENCH_VOLUME"):
        return
    while True:
        try:
            t = app_ladder.read_trigger(app_name)
            if t and t.get("nonce") != LADDER.get("nonce") and LADDER.get("state") not in ("queued", "running"):
                log.info("trigger %s found; starting ladder", t.get("nonce"))
                _start_ladder(LadderReq(**t["request"]), nonce=t.get("nonce"))
        except Exception:
            log.exception("trigger poll failed")
        time.sleep(15)


@app.get("/api/info")
def info():
    return {
        "python": sys.version.split()[0],
        "compute": compute.local_descriptor(),
        "engines": list(adapters.REGISTRY),
        "analysis_engines": list(analysis_adapters.REGISTRY),
        "analysis_algorithms": analysis_spec.algorithm_ids(),
        "spec_version": spec.load()["spec_version"],
        "analysis_spec_version": analysis_spec.load()["spec_version"],
        "datasets": list(spec.load()["datasets"]),
        "packages": {p: _ver(p) for p in ("relate-db", "networkx", "scipy", "gsql2rsql", "prograph",
                                         "databricks-sql-connector", "databricks-sdk", "pyarrow")},
        "busy": _RUN_LOCK.locked(),
        "tmp_disk": _disk("/tmp"),
        "cpu_affinity": len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None,
    }


def _disk(path: str) -> dict:
    import shutil

    u = shutil.disk_usage(path)
    return {"total_mb": round(u.total / 2**20), "free_mb": round(u.free / 2**20)}


@app.post("/api/runs")
def start(req: RunReq):
    if req.track == "analysis":
        bad = [e for e in req.engines if e not in analysis_adapters.REGISTRY]
        bad += [d for d in req.datasets if d not in analysis_spec.load()["datasets"]]
        bad += [q for q in req.queries if q not in analysis_spec.load()["algorithms_by_id"] and req.queries != ["-"]]
    else:
        bad = [e for e in req.engines if e not in adapters.REGISTRY]
        bad += [d for d in req.datasets if d not in spec.load()["datasets"]]
        bad += [q for q in req.queries if q not in spec.load()["queries_by_id"] and req.queries != ["-"]]
    if bad:
        raise HTTPException(400, detail=f"unknown engine/dataset/query: {bad}")
    run_id = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()) + "-app-" + \
        os.environ.get("GRAPHBENCH_APP_COMPUTE_SIZE", "unknown").lower() + \
        (f"-{os.environ['GRAPHBENCH_RUN_TAG']}" if os.environ.get("GRAPHBENCH_RUN_TAG", "none") != "none" else "") + \
        "-" + uuid.uuid4().hex[:6]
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


@app.post("/api/ladder")
def ladder_start(req: LadderReq):
    bad = [d for d in req.datasets if d not in spec.load()["datasets"]]
    bad += [e for e in req.query_engines if e not in adapters.REGISTRY]
    bad += [e for e in req.analysis_engines if e not in analysis_adapters.REGISTRY]
    bad += [t for t in req.tracks if t not in ("query", "analysis")]
    if bad:
        raise HTTPException(400, detail=f"unknown dataset/engine/track: {bad}")
    st = _start_ladder(req)
    return {"ladder_id": st["ladder_id"], "state": st["state"]}


@app.get("/api/ladder")
def ladder_status(log_since: int = 0):
    if not LADDER:
        return {"state": "idle"}
    pers = LADDER.get("persister")
    return {**{k: v for k, v in LADDER.items() if k not in ("log", "persister")},
            "rows_persisted": pers.persisted if pers else 0, "persist_errors": pers.errors if pers else [],
            "log": LADDER["log"][log_since:], "log_total": len(LADDER["log"])}


@app.get("/healthz")
def healthz():
    return {"ok": True}
