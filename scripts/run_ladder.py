#!/usr/bin/env python
"""Run the dataset ladder on one benchmark-runner app: every size, Relate and NetworkX, one pair per app run.

    python scripts/run_ladder.py --app-name graph-bench-runner --tag large \\
        --datasets s100k,s400k,s1m,s1500k,s2m,s3m,s4m,s5m,s7m,s10m,s15m

For each dataset it waits until the Databricks jobs (jobs/generate_delta.py, jobs/build_rl.py) have written the
dataset's manifest to the volume, then runs each engine in its own app run: download, cold open, queries, then the
in-place reload, with peak memory measured inside the container. One pair per run means an app restart loses only
that pair. Run counts follow the size, the same on every app:

    up to about 1.2M nodes: all queries, 4 runs;  up to 2.5M: all queries, 2 runs;  larger: light set, 2 runs

The app's memory watchdog is off by default (--watchdog keeps it), so a failure is the container's own: the
kernel OOM-kills the engine process, the platform restarts the app, or the run stalls until the stall guard kills
it. When the app restarts mid-pair the pair's missing rows are written here with that failure, and the ladder goes
on once the app answers again. Rows go to results/_raw/v2/<tag>/<engine>-<dataset>.jsonl; finished pairs are
skipped on a rerun.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

LIGHT = ["q1_one_hop", "q2_topk_then_match", "q4_vlp_bounded", "q5_vlp_unbounded", "q6_point_two_hop",
         "q7_single_sourced_critical"]
ENGINES = ["relate_databricks_app", "networkx_databricks_app"]


def plan(nodes: int) -> tuple[list[str], int]:
    from graphbench import spec

    if nodes <= 1_200_000:
        return spec.query_ids(), 4
    if nodes <= 2_500_000:
        return spec.query_ids(), 2
    return LIGHT, 2


def manifest(w, volume: str, root: str, ds: str) -> dict | None:
    try:
        return json.loads(w.files.download(f"{volume}/{root}/{ds}/manifest.json").contents.read())
    except Exception:
        return None


def app_ready(client, w, app_name: str, log) -> str:
    """Wait until the app answers and is idle. Starts the app compute if the platform left it stopped."""
    note = ""
    for _ in range(120):
        try:
            if not client.call("GET", "/api/info", timeout=30).get("busy"):
                return note
        except BaseException:
            try:
                state = w.apps.get(app_name).compute_status.state.value
            except Exception:
                state = "?"
            if state == "STOPPED":
                log(f"app compute is STOPPED; starting it")
                note = "app compute was left STOPPED and was started again"
                w.apps.start(app_name).result()
        time.sleep(15)
    raise SystemExit("app did not become ready within 30 min")


def synth_rows(template: dict, run_id: str, engine: str, ds: str, scale: dict, query_ids: list[str], have: set,
               status: str, error: str) -> list[dict]:
    rows = []
    base = {k: template.get(k) for k in template}
    if template.get("engine") != engine:
        base["engine_version"] = None
    base.update(run_id=run_id, engine=engine, dataset=ds, scale=scale, status=status, error=error, rows=None, correct=None,
                correctness_flag=None, correctness_detail=None, result_hash=None, engine_ms=None, e2e_ms=None,
                translate_ms=None, metrics=None, peak_rss_mb=None, rss_mb=None, run_index=None, run_kind=None,
                query_id=None, query_category=None, known_issue=None,
                timestamp=datetime.now(timezone.utc).isoformat(timespec="seconds"))
    if ("setup", None) not in have:
        rows.append(dict(base, phase="setup"))
    for q in query_ids:
        if ("query", q) not in have:
            rows.append(dict(base, phase="query", query_id=q))
    if ("reload", None) not in have:
        rows.append(dict(base, phase="reload"))
    return rows


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--app-name", required=True)
    ap.add_argument("--tag", required=True, help="results subfolder, e.g. medium, large, xlarge")
    ap.add_argument("--datasets", required=True)
    ap.add_argument("--engines", default=",".join(ENGINES))
    ap.add_argument("--dataset-root", default="datasets_spark")
    ap.add_argument("--timeout-s", type=float, default=300)
    ap.add_argument("--watchdog", action="store_true", help="keep the app's memory watchdog (default: off)")
    ap.add_argument("--ready-only", action="store_true",
                    help="run only the sizes whose files are already built, instead of waiting for the rest")
    a = ap.parse_args()

    os.environ["GRAPHBENCH_APP_NAME"] = a.app_name
    import scripts.app_client as client
    from graphbench import warehouse

    client.APP_NAME = a.app_name
    w = warehouse.workspace_client()
    catalog, schema = warehouse.catalog_schema()
    volume = os.environ.get("GRAPHBENCH_VOLUME", f"/Volumes/{catalog}/{schema}/bench")
    out_dir = ROOT / "results" / "_raw" / "v2" / a.tag
    out_dir.mkdir(parents=True, exist_ok=True)

    def log(msg: str) -> None:
        print(f"[{a.tag} {datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)

    template: dict | None = None
    for ds in a.datasets.split(","):
        m = manifest(w, volume, a.dataset_root, ds)
        if m is None and a.ready_only:
            log(f"skip {ds}: not built yet")
            continue
        while m is None:
            log(f"waiting for {ds} to be built")
            time.sleep(60)
            m = manifest(w, volume, a.dataset_root, ds)
        qids, runs = plan(m["nodes"])
        scale = {"clusters": m["clusters"], "nodes": m["nodes"], "edges": m["edges"],
                 "build": m.get("build_method", "laptop")}
        for eng in a.engines.split(","):
            out = out_dir / f"{eng}-{ds}.jsonl"
            done = out.with_suffix(".done")
            if done.exists():
                continue
            if eng.startswith("relate") and m.get("rl_skipped"):
                log(f"skip {eng} {ds}: {m['rl_skipped']}")
                done.write_text("skipped: " + m["rl_skipped"])
                continue
            app_ready(client, w, a.app_name, log)
            if out.exists():
                out.unlink()
            body = {"engines": [eng], "datasets": [ds], "queries": qids, "runs": runs, "timeout_s": a.timeout_s,
                    "mem_limit_mb": None if a.watchdog else 0}
            t0 = time.time()
            started = client.call("POST", "/api/runs", json=body)
            log(f"{eng} {ds}: run started ({len(qids)} queries x {runs})")
            lost = None
            try:
                st = client.wait(started["run_id"], out)
                if st["state"] != "finished":
                    lost = f"app run ended in state {st['state']}: {st.get('error')}"
            except BaseException as e:  # HTTP error or connection loss: the app restarted under us
                lost = f"{type(e).__name__}: {str(e)[:200]}"
            rows = [json.loads(x) for x in out.read_text().splitlines()] if out.exists() else []
            if rows:
                template = rows[0]
            if lost:
                log(f"{eng} {ds}: run lost after {time.time() - t0:.0f} s ({lost}); waiting for the app")
                note = app_ready(client, w, a.app_name, log)
                why = ("the app container restarted during this pair and the run was lost (platform restart, "
                       "likely out of memory)" + (f"; {note}" if note else ""))
                have = {(r.get("phase"), r.get("query_id")) for r in rows}
                if template is None:
                    raise SystemExit("no template row yet; rerun after a pair has completed")
                extra = synth_rows(template, started["run_id"], eng, ds, scale, qids, have, "oom", why)
                with open(out, "a") as f:
                    for r in extra:
                        f.write(json.dumps(r) + "\n")
            st = {r["phase"]: r["status"] for r in rows if r["phase"] != "query"}
            log(f"{eng} {ds}: done in {time.time() - t0:.0f} s; setup={st.get('setup')} reload={st.get('reload')}"
                + (" (lost)" if lost else ""))
            done.write_text("lost" if lost else "ok")
    log("LADDER_COMPLETE")


if __name__ == "__main__":
    main()
