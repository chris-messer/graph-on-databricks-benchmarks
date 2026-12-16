"""The dataset ladder, run inside one benchmark-runner app as a single background job.

For each dataset in ascending order it runs the query track (Relate, NetworkX) and the analysis track (NetworkX),
one (track, engine, dataset) pair at a time, each pair in its own child process (graphbench/run.py and
graphbench/analysis/run.py). Per (track, engine) the climb stops at the first out-of-memory in setup or a query;
larger sizes get "not run: out of memory (projected ...)" rows. Sizes without built files, or whose build ran out
of memory (benchmarks/spec.yaml relate_not_run / networkx_not_run), get not-run rows with that reason.

Progress lives in the volume (app_runs/<run_tag>/<size>/progress.json), so after an app restart the same request
resumes: the pair that was running when the container died is recorded as out of memory for its missing rows.
Rows are persisted by graphbench/app_results.Persister as they are written.
"""
from __future__ import annotations

import io
import json
import os
import shutil
import time
import uuid
from pathlib import Path

from . import adapters, app_results, compute, datasets, results, spec
from . import run as runner
from .analysis import REGISTRY as ANALYSIS_REGISTRY
from .analysis import run as analysis_runner
from .analysis import spec as analysis_spec

QUERY_ENGINES = ["relate_databricks_app", "networkx_databricks_app"]
ANALYSIS_ENGINES = ["networkx_analysis_databricks_app"]
LIGHT = ["q1_one_hop", "q2_topk_then_match", "q4_vlp_bounded", "q5_vlp_unbounded", "q6_point_two_hop",
         "q7_single_sourced_critical"]
RESTART_REASON = "the app container restarted during this pair (platform restart, likely out of memory)"


def plan_query(nodes: int) -> tuple[list[str], int]:
    """The same run counts as the earlier app windows (scripts/run_ladder.py)."""
    if nodes <= 1_200_000:
        return spec.query_ids(), 4
    if nodes <= 2_500_000:
        return spec.query_ids(), 2
    return LIGHT, 2


def plan_analysis(nodes: int) -> tuple[list[str], int]:
    return analysis_spec.algorithm_ids(), (2 if nodes <= 2_500_000 else 1)


def track_of(row: dict) -> str:
    return "analysis" if row.get("engine") in ANALYSIS_REGISTRY else "query"


def app_size() -> str:
    return (compute.local_descriptor().get("app_compute_size") or "unknown").upper()


def _vol() -> str:
    return os.environ["GRAPHBENCH_VOLUME"]


def _w():
    from .warehouse import workspace_client

    return workspace_client()


def progress_path(run_tag: str, size: str) -> str:
    return f"{_vol()}/app_runs/{run_tag}/{size.lower()}/progress.json"


def read_progress(run_tag: str, size: str) -> dict:
    try:
        return json.loads(_w().files.download(progress_path(run_tag, size)).contents.read())
    except Exception:
        return {"done": {}, "oom_at": {}, "current": None, "finished": False}


def write_progress(run_tag: str, size: str, p: dict) -> None:
    p["updated_at"] = results.now_iso()
    _w().files.upload(progress_path(run_tag, size), io.BytesIO(json.dumps(p, indent=1).encode()), overwrite=True)


def _manifest(ds: str) -> dict | None:
    try:
        return json.loads(_w().files.download(f"{datasets.volume_dataset_dir(ds)}/manifest.json").contents.read())
    except Exception:
        return None


def _scale(ds: str, m: dict | None) -> dict:
    if m:
        return {"clusters": m.get("clusters"), "nodes": m.get("nodes"), "edges": m.get("edges"),
                "build": m.get("build_method")}
    a = analysis_spec.load()["datasets"].get(ds, {})
    return {"clusters": spec.dataset(ds).get("clusters"), "nodes": a.get("approx_nodes"),
            "edges": a.get("approx_edges"), "build": None, "approx": True}


def static_not_run(track: str, engine: str, ds: str, m: dict | None) -> str | None:
    d = spec.dataset(ds)
    if track == "query" and engine.startswith("relate"):
        if d.get("relate_not_run"):
            return d["relate_not_run"]
        if m and m.get("rl_skipped"):
            return m["rl_skipped"]
    if m is None:
        if track == "analysis":
            return analysis_spec.dataset(ds).get("networkx_not_run") or d.get("networkx_not_run") or \
                "not run: out of memory (dataset files not built)"
        return d.get("relate_not_run" if engine.startswith("relate") else "networkx_not_run") or \
            "not run: out of memory (dataset files not built)"
    return None


def _ids(track: str, nodes: int | None) -> tuple[list[str], int]:
    return plan_analysis(nodes or 0) if track == "analysis" else plan_query(nodes or 0)


def _engine_ctx(track: str, engine: str) -> dict:
    try:
        a = analysis_runner.get(engine) if track == "analysis" else adapters.get(engine)
        return dict(engine_version=a.version(), compute=a.compute(), known=a.known_issues,
                    reload=getattr(a, "supports_reload", False) and track == "query")
    except Exception:
        return dict(engine_version=None, compute=None, known={}, reload=False)


def fill_rows(track: str, engine: str, ds: str, scale: dict, run_id: str, status: str, reason: str,
              have: set) -> list[dict]:
    """Rows for every phase/query of a pair that has none: not-run or lost pairs."""
    ctx = _engine_ctx(track, engine)
    sv = (analysis_spec.load() if track == "analysis" else spec.load())["spec_version"]
    common = dict(run_id=run_id, spec_version=sv, engine=engine, engine_version=ctx["engine_version"], dataset=ds,
                  scale=scale, compute=ctx["compute"], client=compute.local_descriptor(), status=status,
                  error=reason, metrics={"track": track})
    ids, _ = _ids(track, scale.get("nodes"))
    rows = []
    if ("setup", None) not in have:
        rows.append(results.base_row(**common, phase="setup"))
    for q in ids:
        if ("query", q) not in have:
            cat = (analysis_spec.algorithm(q) if track == "analysis" else spec.query(q)).get("category")
            rows.append(results.base_row(**common, phase="query", query_id=q, query_category=cat,
                                         known_issue=ctx["known"].get(q)))
    if ctx["reload"] and ("reload", None) not in have:
        rows.append(results.base_row(**common, phase="reload"))
    return rows


def _persisted_keys(run_tag: str, size: str, track: str, engine: str, ds: str) -> set:
    from databricks.sdk.service.sql import StatementParameterListItem as P

    resp = _w().statement_execution.execute_statement(
        statement=f"SELECT DISTINCT phase, query_id FROM {app_results.table()} WHERE run_tag = :t AND "
                  "app_compute_size = :s AND track = :k AND engine = :e AND dataset = :d",
        warehouse_id=os.environ["GRAPHBENCH_WAREHOUSE_ID"], wait_timeout="50s",
        parameters=[P(name="t", value=run_tag), P(name="s", value=size), P(name="k", value=track),
                    P(name="e", value=engine), P(name="d", value=ds)])
    data = (resp.result.data_array if resp.result else None) or []
    return {(r[0], r[1]) for r in data}


def _oom_in_load_or_query(out: Path, run_id: str, engine: str, ds: str) -> bool:
    rows = runner._rows_for(out, run_id, engine, ds)
    return any(r.get("status") == "oom" and r.get("phase") in ("setup", "query") for r in rows)


def trigger_path(app_name: str) -> str:
    return f"{_vol()}/app_runs/triggers/{app_name}.json"


def read_trigger(app_name: str) -> dict | None:
    try:
        return json.loads(_w().files.download(trigger_path(app_name)).contents.read())
    except Exception:
        return None


def write_status(run_tag: str, size: str, st: dict) -> None:
    pers = st.get("persister")
    doc = {k: v for k, v in st.items() if k not in ("persister", "log")}
    doc.update(rows_persisted=pers.persisted if pers else 0, rows_pending=len(pers.pending) if pers else 0,
               persist_errors=pers.errors if pers else [], log_tail=st.get("log", [])[-30:],
               heartbeat_at=results.now_iso())
    _w().files.upload(f"{_vol()}/app_runs/{run_tag}/{size.lower()}/status.json",
                      io.BytesIO(json.dumps(doc, indent=1, default=str).encode()), overwrite=True)


def run_ladder(req: dict, st: dict, log) -> None:
    """req: run_tag, datasets (ascending), tracks, query_engines, analysis_engines, timeout_s, watchdog."""
    run_tag, size = req["run_tag"], app_size()
    run_id = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()) + f"-app-{size.lower()}-{run_tag}-" + uuid.uuid4().hex[:6]
    out = Path("/tmp/graphbench/results") / f"{run_id}.jsonl"
    st.update(run_id=run_id, app_compute_size=size, memory_limit_mb=app_results.memory_limit_mb())
    limit = runner.default_mem_limit_mb() if req.get("watchdog") else None
    pers = app_results.Persister(out, run_tag, st["ladder_id"], track_of,
                                 f"results_app/{run_tag}/{size.lower()}/{run_id}.jsonl").start()
    st["persister"] = pers
    p = read_progress(run_tag, size)
    if p.get("finished"):
        log("ladder already finished for this run_tag and app size")
        pers.stop()
        return
    combos = [("query", e) for e in req.get("query_engines", QUERY_ENGINES) if "query" in req["tracks"]] + \
             [("analysis", e) for e in req.get("analysis_engines", ANALYSIS_ENGINES) if "analysis" in req["tracks"]]
    try:
        if p.get("current"):  # the container died during this pair
            track, engine, ds = p["current"].split("|")
            m = _manifest(ds)
            have = _persisted_keys(run_tag, size, track, engine, ds)
            lost = fill_rows(track, engine, ds, _scale(ds, m), run_id, "oom", RESTART_REASON, have)
            results.append(out, lost)
            if ("setup", None) not in have or any(r["phase"] == "query" for r in lost):
                p["oom_at"][f"{track}|{engine}"] = ds
            p["done"][p["current"]] = "oom (app restart)"
            p["restarts"] = p.get("restarts", 0) + 1
            p["current"] = None
            log(f"resumed after an app restart during {track} {engine} {ds}: {len(lost)} rows recorded as oom")
            write_progress(run_tag, size, p)
        for ds in req["datasets"]:
            m = _manifest(ds)
            scale = _scale(ds, m)
            for track, engine in combos:
                key = f"{track}|{engine}|{ds}"
                if key in p["done"]:
                    continue
                st["current"] = key
                reason = static_not_run(track, engine, ds, m)
                first_oom = p["oom_at"].get(f"{track}|{engine}")
                if reason is None and first_oom:
                    reason = (f"not run: out of memory (projected: {engine} ran out of memory at {first_oom} "
                              f"on this {size} app)")
                if reason:
                    status = "skipped"
                    results.append(out, fill_rows(track, engine, ds, scale, run_id, status, reason, set()))
                    p["done"][key] = "not_run"
                    log(f"{key}: {reason}")
                    write_progress(run_tag, size, p)
                    continue
                ids, runs = _ids(track, scale.get("nodes"))
                p["current"] = key
                write_progress(run_tag, size, p)
                log(f"start {key}: {len(ids)} x {runs} runs")
                if track == "analysis":
                    summ = analysis_runner.run_isolated(engine, ds, ids, runs, out, run_id, None, limit,
                                                        respect_ceilings=False, log=log)
                else:
                    summ = runner.run_isolated(engine, ds, ids, runs, out, run_id, req.get("timeout_s", 300),
                                               limit, log=log)
                pers.flush()
                if _oom_in_load_or_query(out, run_id, engine, ds):
                    p["oom_at"][f"{track}|{engine}"] = ds
                p["done"][key] = summ["status"]
                p["current"] = None
                st["pairs"].append({**summ, "track": track})
                log("PAIR " + json.dumps({**summ, "track": track}))
                write_progress(run_tag, size, p)
            shutil.rmtree(datasets.dataset_dir(ds), ignore_errors=True)  # container disk is limited
        p["finished"] = True
        write_progress(run_tag, size, p)
    finally:
        st["current"] = None
        pers.stop()
