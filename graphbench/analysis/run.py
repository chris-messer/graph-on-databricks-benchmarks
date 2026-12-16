"""Run the analysis-track benchmark spec for a set of engines and datasets, emitting JSONL rows
that conform to benchmarks/results.schema.json.

    python -m graphbench.analysis.run --engines networkx_analysis_local --datasets poc,s100k --runs 2
    python -m graphbench.analysis.run --engines networkx_analysis_local --datasets poc,s100k --build-reference

Like graphbench/run.py, each (engine, dataset) pair runs in an isolated child process under a RSS
memory watchdog so container OOMs become clean status="oom" rows. Datasets that exceed an app
compute size's NetworkX RAM ceiling can be recorded directly as status="oom" / "not run: out of memory"
via --respect-ceilings without crashing the container.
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

from .. import compute, datasets, results
from ..adapters.base import Unsupported
from ..run import _classify, _tree_rss_mb, default_mem_limit_mb, load_scale
from . import REGISTRY, get
from . import spec as analysis_spec
from . import verify

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
RAW_DIR = REPO_ROOT / "results" / "_raw"


def default_run_id() -> str:
    loc = compute.local_descriptor()
    tag = loc["location"] + (f"-{loc['app_compute_size'].lower()}" if loc.get("app_compute_size") else "")
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-analysis-" + tag


class _Timeout(Exception):
    pass


def _alarm(_sig, _frm):
    raise _Timeout("algorithm timed out")


def record_ceiling_not_run(engine: str, dataset_name: str, algo_ids: list[str], out: Path,
                           run_id: str, reason: str) -> dict:
    """Write setup + algorithm rows recording a dataset skipped due to memory ceiling."""
    s = analysis_spec.load()
    try:
        a = get(engine)
        version, comp = a.version(), a.compute()
    except Exception:
        version, comp = None, compute.local_descriptor()
    ctx = dict(
        run_id=run_id,
        spec_version=s["spec_version"],
        engine=engine,
        engine_version=version,
        dataset=dataset_name,
        scale=load_scale(dataset_name),
        compute=comp,
        client=compute.local_descriptor(),
    )
    rows = [results.base_row(**ctx, phase="setup", status="skipped", error=reason,
                             metrics={"track": "analysis", "not_run_reason": reason})]
    for aid in algo_ids:
        acfg = analysis_spec.algorithm(aid)
        rows.append(results.base_row(
            **ctx,
            phase="query",
            query_id=aid,
            query_category=acfg.get("category"),
            status="skipped",
            error=reason,
            metrics={"track": "analysis", "not_run_reason": reason},
        ))
    results.append(out, rows)
    return {"engine": engine, "dataset": dataset_name, "exit_code": 0, "status": "skipped",
            "reason": reason, "peak_tree_rss_mb": 0.0, "seconds": 0.0}


def run_pair(engine: str, dataset_name: str, algo_ids: list[str], runs: int, out: Path, run_id: str,
             timeout_s: float | None = None, build_reference: bool = False) -> None:
    """Run all requested analysis algorithms for one (engine, dataset) pair in this process."""
    s = analysis_spec.load()
    adapter = get(engine)
    use_alarm = threading.current_thread() is threading.main_thread()
    client = compute.local_descriptor()
    scale = load_scale(dataset_name)
    try:
        version, comp = adapter.version(), adapter.compute()
        setup_error = None
    except Exception as e:
        version, comp = None, None
        setup_error = f"{type(e).__name__}: {e}"

    ctx = dict(
        run_id=run_id,
        spec_version=s["spec_version"],
        engine=engine,
        engine_version=version,
        dataset=dataset_name,
        scale=scale,
        compute=comp,
        client=client,
    )

    def algo_row(a_cfg, **kw):
        return results.base_row(
            **ctx,
            phase="query",
            query_id=a_cfg["id"],
            query_category=a_cfg.get("category"),
            known_issue=adapter.known_issues.get(a_cfg["id"]),
            **kw,
        )

    algos = [analysis_spec.algorithm(aid) for aid in algo_ids]
    setup_metrics = {}
    if setup_error is None:
        t0 = time.perf_counter()
        try:
            setup_metrics = adapter.setup(dataset_name)
        except Exception as e:
            setup_error = f"{type(e).__name__}: {e}"
            traceback.print_exc()
        setup_ms = round((time.perf_counter() - t0) * 1000, 1)
        if adapter.in_process:
            import shutil

            du = shutil.disk_usage(datasets.data_dir())
            setup_metrics = {
                **setup_metrics,
                "track": "analysis",
                "disk_free_mb": round(du.free / 2**20),
                "disk_total_mb": round(du.total / 2**20),
            }
        if setup_metrics.get("nodes") and not scale.get("nodes"):
            scale["nodes"] = setup_metrics["nodes"]
            scale["edges"] = setup_metrics.get("edges")
    else:
        setup_ms = None

    st_status = "ok" if setup_error is None else _classify(Exception(setup_error))
    results.append(out, [results.base_row(
        **ctx,
        phase="setup",
        status=st_status,
        error=setup_error,
        e2e_ms=setup_ms,
        engine_ms=setup_metrics.get("load_ms"),
        metrics=setup_metrics,
        peak_rss_mb=compute.peak_rss_mb() if adapter.in_process else None,
        rss_mb=compute.current_rss_mb() if adapter.in_process else None,
    )])
    if setup_error is not None:
        results.append(out, [algo_row(a, status=st_status, error=f"setup failed: {setup_error}") for a in algos])
        return

    expected = verify.load_expected(dataset_name)
    built_summaries: dict[str, dict] = {}
    n_nodes = scale.get("nodes") or setup_metrics.get("nodes")

    for a_cfg in algos:
        aid = a_cfg["id"]
        ok, reason = adapter.supports(a_cfg)
        if not ok:
            results.append(out, [algo_row(a_cfg, status="unsupported", error=reason)])
            continue
        per_timeout = analysis_spec.timeout_for(aid, nodes=n_nodes, override_s=timeout_s)
        a_rows = []
        for i in range(runs):
            kind = "cold" if i == 0 else "warm"
            w0 = time.time()
            if use_alarm:
                signal.signal(signal.SIGALRM, _alarm)
                signal.alarm(max(1, int(per_timeout)))
            try:
                res = adapter.run_analysis(a_cfg)
            except Unsupported as e:
                a_rows.append(algo_row(a_cfg, run_index=i, run_kind=kind, status="unsupported", error=str(e)))
                break
            except BaseException as e:  # noqa: BLE001
                if isinstance(e, KeyboardInterrupt):
                    raise
                a_rows.append(algo_row(
                    a_cfg,
                    run_index=i,
                    run_kind=kind,
                    status=_classify(e),
                    error=f"{type(e).__name__}: {e}"[:2000],
                    e2e_ms=round((time.time() - w0) * 1000, 1),
                    peak_rss_mb=compute.peak_rss_mb() if adapter.in_process else None,
                    rss_mb=compute.current_rss_mb() if adapter.in_process else None,
                ))
                break
            finally:
                if use_alarm:
                    signal.alarm(0)

            built_summaries[aid] = res.summary
            if build_reference and aid not in expected:
                # Self-reference when explicitly building the oracle file.
                expected[aid] = {"summary": res.summary, "hash": verify.summary_hash(aid, res.summary)}

            correct, cflag, cdetail = verify.compare_summary(aid, res.summary, expected.get(aid), a_cfg)
            rhash = verify.summary_hash(aid, res.summary)
            row = algo_row(
                a_cfg,
                run_index=i,
                run_kind=kind,
                status="ok",
                rows=res.rows,
                result_hash=rhash,
                correct=correct,
                correctness_flag=cflag,
                correctness_detail=cdetail,
                engine_ms=round(res.engine_ms, 3),
                e2e_ms=round(res.e2e_ms, 3),
                metrics={"track": "analysis", **res.extra, "summary": res.summary},
                peak_rss_mb=compute.peak_rss_mb() if adapter.in_process else None,
                rss_mb=compute.current_rss_mb() if adapter.in_process else None,
            )
            a_rows.append(row)
            print(f"[{engine} {dataset_name} {aid} run {i}] e2e={res.e2e_ms:.1f}ms "
                  f"engine={res.engine_ms:.1f}ms flag={cflag}", flush=True)
        results.append(out, a_rows)

    if build_reference and built_summaries:
        ref_path = verify.write_expected(dataset_name, engine, version or "unknown", built_summaries)
        print(f"[{engine} {dataset_name}] wrote reference summaries to {ref_path}", flush=True)

    adapter.teardown()


def run_isolated(engine: str, dataset_name: str, algo_ids: list[str], runs: int, out: Path, run_id: str,
                 timeout_s: float | None = None, mem_limit_mb: float | None = None,
                 respect_ceilings: bool = True, build_reference: bool = False, log=print) -> dict:
    import psutil

    if respect_ceilings and engine.startswith("networkx_"):
        comp_desc = compute.local_descriptor()
        app_size = comp_desc.get("app_compute_size") if comp_desc.get("location") == "databricks_app" else None
        reason = analysis_spec.networkx_not_run_reason(dataset_name, app_size=app_size)
        if reason:
            log(f"skip {engine} on {dataset_name}: {reason}")
            return record_ceiling_not_run(engine, dataset_name, algo_ids, out, run_id, reason)

    cmd = [
        sys.executable, "-m", "graphbench.analysis.run", "--child",
        "--engines", engine,
        "--datasets", dataset_name,
        "--algorithms", ",".join(algo_ids) or "-",
        "--runs", str(runs),
        "--out", str(out),
        "--run-id", run_id,
    ]
    if timeout_s is not None:
        cmd += ["--timeout-s", str(timeout_s)]
    if build_reference:
        cmd.append("--build-reference")

    env = dict(os.environ, RELATE_TELEMETRY="off", PYTHONUNBUFFERED="1",
               OMP_NUM_THREADS="1", OPENBLAS_NUM_THREADS="1")
    t0 = time.time()
    proc = subprocess.Popen(cmd, cwd=str(REPO_ROOT), env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True)
    ps = psutil.Process(proc.pid)
    peak, killed, stalled = 0.0, None, False
    tail: list[str] = []
    last_out = [time.time()]
    n_nodes = load_scale(dataset_name).get("nodes")
    max_algo_timeout = max((analysis_spec.timeout_for(aid, nodes=n_nodes, override_s=timeout_s) for aid in algo_ids),
                           default=600.0)
    stall_s = max(900.0, max_algo_timeout + 120.0)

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

    existing = [r for r in (results.read(out) if out.exists() else [])
                if r.get("run_id") == run_id and r.get("engine") == engine and r.get("dataset") == dataset_name]
    done = {(r.get("phase"), r.get("query_id")) for r in existing}
    missing_status = None
    if stalled:
        missing_status, why = "timeout", killed
    elif killed or rc in (-9, 137):
        missing_status, why = "oom", killed or f"child process killed (exit {rc}), likely out of memory"
    elif rc != 0:
        missing_status, why = "error", f"child process exited {rc}: " + " | ".join(tail[-5:])

    if missing_status:
        s = analysis_spec.load()
        try:
            a = get(engine)
            version, comp, known = a.version(), a.compute(), a.known_issues
        except Exception:
            version, comp, known = None, None, {}
        common = dict(
            run_id=run_id,
            spec_version=s["spec_version"],
            engine=engine,
            dataset=dataset_name,
            scale=load_scale(dataset_name),
            engine_version=version,
            compute=comp,
            client=compute.local_descriptor(),
            status=missing_status,
            error=why,
            peak_rss_mb=round(peak, 1),
            metrics={"track": "analysis"},
        )
        fill = []
        if ("setup", None) not in done:
            fill.append(results.base_row(**common, phase="setup"))
        for aid in algo_ids:
            if ("query", aid) not in done:
                acfg = analysis_spec.algorithm(aid)
                fill.append(results.base_row(**common, phase="query", query_id=aid,
                                             query_category=acfg.get("category"), known_issue=known.get(aid)))
        results.append(out, fill)

    return {"engine": engine, "dataset": dataset_name, "exit_code": rc, "status": missing_status or "ok",
            "peak_tree_rss_mb": round(peak, 1), "seconds": round(time.time() - t0, 1), "killed": killed}


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--engines", required=True, help="comma-separated: " + ", ".join(REGISTRY))
    ap.add_argument("--datasets", required=True, help="comma-separated: " + ", ".join(analysis_spec.load()["datasets"]))
    ap.add_argument("--algorithms", default="", help="comma-separated algorithm ids (default: all)")
    ap.add_argument("--runs", type=int, default=2, help="runs per algorithm: 1 cold + (runs-1) warm")
    ap.add_argument("--timeout-s", type=float, default=None, help="override per-algorithm timeout seconds")
    ap.add_argument("--mem-limit-mb", type=float, default=None)
    ap.add_argument("--no-respect-ceilings", action="store_true",
                    help="attempt datasets even if marked above the app memory ceiling in analysis_spec.yaml")
    ap.add_argument("--build-reference", action="store_true",
                    help="write analysis_expected.json under data/<dataset>/ from this run's summaries")
    ap.add_argument("--out", default=None)
    ap.add_argument("--run-id", default=None)
    ap.add_argument("--no-isolate", action="store_true")
    ap.add_argument("--child", action="store_true", help=argparse.SUPPRESS)
    a = ap.parse_args(argv)

    run_id = a.run_id or default_run_id()
    out = Path(a.out) if a.out else RAW_DIR / f"{run_id}.jsonl"
    engines = [e for e in a.engines.split(",") if e]
    dsets = [d for d in a.datasets.split(",") if d]
    aids = [] if a.algorithms == "-" else ([x for x in a.algorithms.split(",") if x] or analysis_spec.algorithm_ids())
    for e in engines:
        if e not in REGISTRY:
            ap.error(f"unknown analysis engine {e}")

    if a.child or a.no_isolate:
        for d in dsets:
            for e in engines:
                run_pair(e, d, aids, a.runs, out, run_id, a.timeout_s, build_reference=a.build_reference)
        return

    limit = a.mem_limit_mb if a.mem_limit_mb is not None else default_mem_limit_mb()
    for d in dsets:
        for e in engines:
            summary = run_isolated(
                e, d, aids, a.runs, out, run_id, a.timeout_s, limit,
                respect_ceilings=not a.no_respect_ceilings,
                build_reference=a.build_reference,
            )
            print("ANALYSIS_PAIR " + json.dumps(summary), flush=True)
    print(f"results: {out}")


if __name__ == "__main__":
    main()
