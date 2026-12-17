"""Run the benchmark spec for a set of engines and datasets and append results rows to a JSONL file.

    python -m graphbench.run --engines relate_local,networkx_local --datasets poc,s100k --runs 4

Each (engine, dataset) pair runs in its own child process, so peak RSS is per engine and an
out-of-memory kill only ends that pair. A watchdog kills the child when its memory passes
--mem-limit-mb (default in a Databricks App: the container limit minus headroom), and every query
the child did not reach is still recorded (status oom/error), never dropped.
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import threading
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

from . import adapters, compute, datasets, normalize, results, spec
from .adapters.base import TranslateError, Unsupported

REPO_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = REPO_ROOT / "results" / "_raw"


def default_run_id() -> str:
    loc = compute.local_descriptor()
    tag = loc["location"] + (f"-{loc['app_compute_size'].lower()}" if loc.get("app_compute_size") else "")
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + tag


def derive_sparql_expected(cypher_expected: dict) -> dict:
    """Derive SPARQL expected entries from Cypher expected.json for approximate queries."""
    s = spec.load()
    out = {}
    for q in s["queries"]:
        qid = q["id"]
        src = cypher_expected.get(qid)
        if not src:
            continue
        if q.get("language_expressibility") == "approximate" and src.get("signatures") is not None:
            unique_nodes = sorted({(row[0],) for row in src["signatures"]})
            out[qid] = {
                "engine": f"{src.get('engine')}+sparql_projection",
                "derived_from": f"expected.json#queries.{qid}",
                "rows": len(unique_nodes),
                "hash": normalize.result_hash(unique_nodes),
                "signatures": [list(t) for t in unique_nodes],
            }
        else:
            out[qid] = src
    return out


def load_expected(dataset: str, query_language: str = "cypher") -> dict:
    """Reference answers; SPARQL loads expected_sparql.json (or derives from expected.json)."""
    if query_language == "sparql":
        try:
            datasets.ensure_local(dataset, ("expected_sparql.json",))
            return json.loads((datasets.dataset_dir(dataset) / "expected_sparql.json").read_text()).get("queries", {})
        except Exception:
            pass
        base = load_expected(dataset, "cypher")
        return derive_sparql_expected(base) if base else {}
    for name in ("expected.json", "expected_prograph.json"):
        try:
            datasets.ensure_local(dataset, (name,))
            return json.loads((datasets.dataset_dir(dataset) / name).read_text()).get("queries", {})
        except Exception:
            continue
    return {}


def load_scale(dataset: str) -> dict:
    try:
        datasets.ensure_local(dataset, ("manifest.json",))
    except Exception:
        pass
    m = datasets.read_manifest(datasets.dataset_dir(dataset))
    return {"clusters": spec.dataset(dataset)["clusters"], "nodes": m.get("nodes"), "edges": m.get("edges"),
            "build": m.get("build_method", "laptop")}


class _Timeout(Exception):
    pass


def _alarm(_sig, _frm):
    raise _Timeout()


def _classify(e: BaseException) -> str:
    msg = f"{type(e).__name__}: {e}".lower()
    if isinstance(e, (_Timeout, TimeoutError)) or "timeout" in msg or "timed out" in msg:
        return "timeout"
    if isinstance(e, MemoryError) or "out of memory" in msg:
        return "oom"
    return "error"


def _flag(status: str, correct) -> str | None:
    if status != "ok":
        return None
    return {True: "correct", False: "silent_wrong_answer"}.get(correct, "unverified")


def run_pair(engine: str, dataset: str, query_ids: list[str], runs: int, out: Path, run_id: str,
             timeout_s: float) -> None:
    """Run every query for one engine on one dataset, in this process."""
    s = spec.load()
    adapter = adapters.get(engine)
    use_alarm = threading.current_thread() is threading.main_thread()
    client = compute.local_descriptor()
    try:
        version, comp = adapter.version(), adapter.compute()
    except Exception as e:
        version, comp = None, None
        setup_error = f"{type(e).__name__}: {e}"
    else:
        setup_error = None
    ctx = dict(run_id=run_id, spec_version=s["spec_version"], engine=engine, engine_version=version,
               dataset=dataset, scale=load_scale(dataset), compute=comp, client=client,
               track=adapter.track, query_language=adapter.query_language)
    if adapter.track == "sparql":
        ctx["result_from_cache"] = False

    def query_row(q, **kw):
        return results.base_row(**ctx, query_id=q["id"], query_category=q.get("category"),
                                known_issue=adapter.known_issues.get(q["id"]), **kw)

    queries = [spec.query(qid) for qid in query_ids]
    setup_metrics = {}
    if setup_error is None:
        t0 = time.perf_counter()
        try:
            setup_metrics = adapter.setup(dataset)
        except Exception as e:
            setup_error = f"{type(e).__name__}: {e}"
            traceback.print_exc()
        setup_ms = round((time.perf_counter() - t0) * 1000, 1)
        if adapter.in_process:
            import shutil

            du = shutil.disk_usage(datasets.data_dir())
            setup_metrics = {**setup_metrics, "disk_free_mb": round(du.free / 2**20),
                             "disk_total_mb": round(du.total / 2**20)}
    else:
        setup_ms = None
    status = "ok" if setup_error is None else _classify(Exception(setup_error))
    results.append(out, [results.base_row(
        **ctx, phase="setup", status=status, error=setup_error, e2e_ms=setup_ms,
        engine_ms=setup_metrics.get("load_ms"), metrics=setup_metrics,
        peak_rss_mb=compute.peak_rss_mb() if adapter.in_process else None,
        rss_mb=compute.current_rss_mb() if adapter.in_process else None)])
    if setup_error is not None:
        results.append(out, [query_row(q, status=status, error=f"setup failed: {setup_error}") for q in queries])
        return

    expected = load_expected(dataset, query_language=adapter.query_language)
    deferred: list[dict] = []
    windows: list[tuple[float, float]] = []
    for q in queries:
        ok, reason = adapter.supports(q)
        if not ok:
            results.append(out, [query_row(q, status="unsupported", error=reason)])
            continue
        q_key = (q.get("sparql_key") or q["key"]) if adapter.query_language == "sparql" else q["key"]
        q_rows = []
        for i in range(runs):
            kind = "cold" if i == 0 else "warm"
            w0 = time.time()
            if use_alarm and not adapter.deferred_engine_time:
                signal.signal(signal.SIGALRM, _alarm)
                signal.alarm(int(timeout_s) + 30)
            try:
                res = adapter.run(q)
            except Unsupported as e:
                print(f"[{engine} {dataset} {q['id']} run {i}] UNSUPPORTED: {e}", flush=True)
                q_rows.append(query_row(q, run_index=i, run_kind=kind, status="unsupported", error=str(e)))
                break
            except TranslateError as e:
                err_txt = str(e) if adapter.track == "sparql" else str(e)[:2000]
                print(f"[{engine} {dataset} {q['id']} run {i}] TRANSLATE_ERROR: {e}", flush=True)
                q_rows.append(query_row(q, run_index=i, run_kind=kind, status="translate_error", error=err_txt))
                break
            except BaseException as e:  # noqa: BLE001 - every failure is recorded
                if isinstance(e, KeyboardInterrupt):
                    raise
                raw_err = f"{type(e).__name__}: {e}"
                print(f"[{engine} {dataset} {q['id']} run {i}] ERROR: {raw_err}", flush=True)
                err_txt = raw_err if adapter.track == "sparql" else raw_err[:2000]
                q_rows.append(query_row(q, run_index=i, run_kind=kind, status=_classify(e),
                                        error=err_txt,
                                        e2e_ms=round((time.time() - w0) * 1000, 1)))
                break
            finally:
                if use_alarm and not adapter.deferred_engine_time:
                    signal.alarm(0)
            w1 = time.time()
            sigs = normalize.signatures(res.rows, q_key)
            correct, detail = normalize.compare(sigs, expected.get(q["id"]))
            flag = _flag("ok", correct)
            oracle = (expected.get(q["id"]) or {}).get("oracle")
            if oracle and correct is not None:
                flag = "agrees_with_prograph" if correct else "disagrees_with_prograph"
                detail = {**detail, "checked_against": oracle}
            row = query_row(q, run_index=i, run_kind=kind, status="ok", rows=len(sigs),
                            result_hash=normalize.result_hash(sigs), correct=correct,
                            correctness_flag=flag,
                            correctness_basis=("prograph_cross_check" if oracle and correct is not None
                                               else "expected_sparql" if adapter.query_language == "sparql" and correct is not None
                                               else None),
                            correctness_detail=detail,
                            engine_ms=res.engine_ms, e2e_ms=round(res.e2e_ms, 3), translate_ms=res.translate_ms,
                            metrics=res.extra or None,
                            peak_rss_mb=compute.peak_rss_mb() if adapter.in_process else None,
                            rss_mb=compute.current_rss_mb() if adapter.in_process else None)
            if adapter.deferred_engine_time:
                row["_window"] = (w0, w1)
            q_rows.append(row)
            print(f"[{engine} {dataset} {q['id']} run {i}] rows={len(sigs)} e2e={res.e2e_ms:.1f}ms "
                  f"correct={correct}", flush=True)
        if adapter.deferred_engine_time:
            deferred.extend(q_rows)
        else:
            results.append(out, q_rows)
    if adapter.supports_reload:
        print(f"[{engine} {dataset} reload] start", flush=True)
        t0, err, m = time.perf_counter(), None, {}
        try:
            m = adapter.reload()
        except Exception as e:  # noqa: BLE001
            err = f"{type(e).__name__}: {e}"[:2000]
        status = "ok" if err is None else _classify(Exception(err))
        results.append(out, [results.base_row(
            **ctx, phase="reload", status=status, error=err, e2e_ms=round((time.perf_counter() - t0) * 1000, 1),
            engine_ms=m.get("load_ms"), metrics=m or None, peak_rss_mb=compute.peak_rss_mb(),
            rss_mb=compute.current_rss_mb())])
        print(f"[{engine} {dataset} reload] {status} load_ms={m.get('load_ms')}", flush=True)
    adapter.teardown()

    if deferred:
        timed = [r for r in deferred if "_window" in r]
        try:
            from . import warehouse

            client_app = getattr(adapter, "client_application", None) or "SQL Connector for Python"
            wait_s = 45.0 if getattr(adapter, "track", None) == "sparql" else 150.0
            server = warehouse.server_times([r["_window"] for r in timed], wait_s=wait_s, client_app_substr=client_app)
        except Exception as e:
            server = [None] * len(timed)
            print(f"WARN: could not read warehouse query history: {e}", flush=True)
        for r, st in zip(timed, server):
            r["metrics"] = {**(r["metrics"] or {}), "client_window": [round(x, 3) for x in r.pop("_window")]}
            if st:
                r["engine_ms"] = st["total_time_ms"]
                r["metrics"]["server"] = st
                if r.get("track") == "sparql":
                    r["result_from_cache"] = bool(st.get("result_from_cache", False))
            elif r.get("track") == "sparql":
                print(f"WARN: missing warehouse query history match for {r.get('dataset')}/{r.get('query_id')} run {r.get('run_index')}", flush=True)
        results.append(out, deferred)


# ---------------------------------------------------------------- isolation + watchdog
def _tree_rss_mb(proc) -> float:
    try:
        total = proc.memory_info().rss
        for c in proc.children(recursive=True):
            try:
                total += c.memory_info().rss
            except Exception:
                pass
        return total / (1024 * 1024)
    except Exception:
        return 0.0


def default_mem_limit_mb() -> float | None:
    if not compute.is_databricks_app():
        return None
    limit = compute.cgroup_memory_limit_mb()
    if not limit:
        return None
    return max(256.0, limit - (compute.current_rss_mb() or 300) - 400)


def run_isolated(engine: str, dataset: str, query_ids: list[str], runs: int, out: Path, run_id: str,
                 timeout_s: float, mem_limit_mb: float | None, log=print) -> dict:
    import psutil

    cmd = [sys.executable, "-m", "graphbench.run", "--child", "--engines", engine, "--datasets", dataset,
           "--queries", ",".join(query_ids) or "-", "--runs", str(runs), "--out", str(out), "--run-id", run_id,
           "--timeout-s", str(timeout_s)]
    env = dict(os.environ, RELATE_TELEMETRY="off", GRAPHBENCH_TIMEOUT_S=str(timeout_s), PYTHONUNBUFFERED="1")
    t0 = time.time()
    proc = subprocess.Popen(cmd, cwd=str(REPO_ROOT), env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True)
    ps = psutil.Process(proc.pid)
    peak, killed, stalled = 0.0, None, False
    tail: list[str] = []
    last_out = [time.time()]
    stall_s = max(600.0, timeout_s + 60)  # a reload or open that thrashes near the memory limit can hang for good

    def pump():
        for line in proc.stdout:
            last_out[0] = time.time()
            tail.append(line.rstrip())
            del tail[:-40]
            log(line.rstrip())

    th = threading.Thread(target=pump, daemon=True)
    th.start()
    while proc.poll() is None:
        rss = _tree_rss_mb(ps)
        peak = max(peak, rss)
        if mem_limit_mb and rss > mem_limit_mb:
            killed = f"killed by watchdog at {rss:.0f} MB RSS (limit {mem_limit_mb:.0f} MB)"
            proc.kill()
            break
        if time.time() - last_out[0] > stall_s:
            killed, stalled = f"killed after {stall_s:.0f} s without progress at {rss:.0f} MB RSS", True
            proc.kill()
            break
        time.sleep(0.25)
    proc.wait()
    th.join(timeout=5)
    rc = proc.returncode

    done = {(r.get("phase"), r.get("query_id")) for r in _rows_for(out, run_id, engine, dataset)}
    missing_status = None
    if stalled:
        missing_status, why = "timeout", killed
    elif killed or rc in (-9, 137):
        missing_status, why = "oom", killed or f"child process killed (exit {rc}), likely out of memory"
    elif rc != 0:
        missing_status, why = "error", f"child process exited {rc}: " + " | ".join(tail[-5:])
    if missing_status:
        s = spec.load()
        try:
            a = adapters.get(engine)
            ctx = dict(engine_version=a.version(), compute=a.compute(), known=a.known_issues,
                       reload=a.supports_reload, track=a.track, query_language=a.query_language)
        except Exception:
            ctx = dict(engine_version=None, compute=None, known={}, reload=False,
                       track="query", query_language="cypher")
        common = dict(run_id=run_id, spec_version=s["spec_version"], engine=engine, dataset=dataset,
                      scale=load_scale(dataset), engine_version=ctx["engine_version"], compute=ctx["compute"],
                      client=compute.local_descriptor(), track=ctx["track"], query_language=ctx["query_language"],
                      status=missing_status, error=why, peak_rss_mb=round(peak, 1))
        rows = []
        if ("setup", None) not in done:
            rows.append(results.base_row(**common, phase="setup"))
        for qid in query_ids:
            if ("query", qid) not in done:
                q = spec.query(qid)
                rows.append(results.base_row(**common, query_id=qid, query_category=q.get("category"),
                                             known_issue=ctx["known"].get(qid)))
        if ctx["reload"] and ("reload", None) not in done:
            rows.append(results.base_row(**common, phase="reload"))
        results.append(out, rows)
    return {"engine": engine, "dataset": dataset, "exit_code": rc, "status": missing_status or "ok",
            "peak_tree_rss_mb": round(peak, 1), "seconds": round(time.time() - t0, 1), "killed": killed}


def _rows_for(out: Path, run_id: str, engine: str, dataset: str) -> list[dict]:
    if not out.exists():
        return []
    return [r for r in results.read(out)
            if r.get("run_id") == run_id and r.get("engine") == engine and r.get("dataset") == dataset]


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--engines", required=True, help="comma-separated registry names: " + ", ".join(adapters.REGISTRY))
    ap.add_argument("--datasets", required=True, help="comma-separated: " + ", ".join(spec.load()["datasets"]))
    ap.add_argument("--queries", default="", help="comma-separated query ids (default: all; '-' = none, setup and reload only)")
    ap.add_argument("--runs", type=int, default=4, help="runs per query: 1 cold + (runs-1) warm")
    ap.add_argument("--timeout-s", type=float, default=300.0)
    ap.add_argument("--mem-limit-mb", type=float, default=None)
    ap.add_argument("--out", default=None)
    ap.add_argument("--run-id", default=None)
    ap.add_argument("--no-isolate", action="store_true", help="run in this process (no watchdog)")
    ap.add_argument("--child", action="store_true", help=argparse.SUPPRESS)
    a = ap.parse_args(argv)

    run_id = a.run_id or default_run_id()
    out = Path(a.out) if a.out else RAW_DIR / f"{run_id}.jsonl"
    engines = [e for e in a.engines.split(",") if e]
    dsets = [d for d in a.datasets.split(",") if d]
    qids = [] if a.queries == "-" else ([q for q in a.queries.split(",") if q] or spec.query_ids())
    os.environ["GRAPHBENCH_TIMEOUT_S"] = str(a.timeout_s)
    for e in engines:
        if e not in adapters.REGISTRY:
            ap.error(f"unknown engine {e}")

    if a.child or a.no_isolate:
        for d in dsets:
            for e in engines:
                run_pair(e, d, qids, a.runs, out, run_id, a.timeout_s)
        return
    limit = a.mem_limit_mb if a.mem_limit_mb is not None else default_mem_limit_mb()
    for d in dsets:
        for e in engines:
            summary = run_isolated(e, d, qids, a.runs, out, run_id, a.timeout_s, limit)
            print("PAIR " + json.dumps(summary), flush=True)
    print(f"results: {out}")


if __name__ == "__main__":
    main()
