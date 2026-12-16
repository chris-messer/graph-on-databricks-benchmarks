#!/usr/bin/env python
"""Drive the benchmark-runner app from a laptop: start runs, poll them, and save the results rows.

The app URL and an OAuth token come from the CLI profile (DATABRICKS_CONFIG_PROFILE, default
messer-sandbox) at run time; neither is printed or written to disk.

    python scripts/app_client.py info
    python scripts/app_client.py run --engines relate_databricks_app --datasets poc,s100k --runs 4
    python scripts/app_client.py status <run_id>
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from graphbench.warehouse import workspace_client  # noqa: E402

APP_NAME = os.environ.get("GRAPHBENCH_APP_NAME", "graph-bench-runner")


def _base_and_headers():
    w = workspace_client()
    url = w.apps.get(APP_NAME).url.rstrip("/")
    return url, w.config.authenticate()


def call(method: str, path: str, **kw):
    url, headers = _base_and_headers()
    r = requests.request(method, url + path, headers=headers, timeout=kw.pop("timeout", 120), **kw)
    if r.status_code >= 400:
        raise SystemExit(f"{method} {path} -> HTTP {r.status_code}: {r.text[:500]}")
    return r.json()


def wait(run_id: str, out: Path | None, poll_s: float = 15.0) -> dict:
    seen, log_seen = 0, 0
    while True:
        st = call("GET", f"/api/runs/{run_id}?since={seen}&log_since={log_seen}")
        for line in st.get("log", []):
            print("  app> " + line, flush=True)
        log_seen = st.get("log_total", log_seen)
        if out is not None and st.get("rows"):
            out.parent.mkdir(parents=True, exist_ok=True)
            with open(out, "a") as f:
                for r in st["rows"]:
                    f.write(json.dumps(r) + "\n")
        seen = st.get("rows_total", seen)
        if st["state"] in ("finished", "failed"):
            return st
        time.sleep(poll_s)


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("info")
    r = sub.add_parser("run")
    r.add_argument("--track", default="query", choices=("query", "analysis"))
    r.add_argument("--engines", required=True)
    r.add_argument("--datasets", required=True)
    r.add_argument("--queries", default="")
    r.add_argument("--runs", type=int, default=4)
    r.add_argument("--timeout-s", type=float, default=300)
    r.add_argument("--mem-limit-mb", type=float, default=None,
                   help="watchdog limit in the app (default: container limit minus headroom; 0 = no watchdog)")
    r.add_argument("--no-respect-ceilings", action="store_true",
                   help="probe past analysis_spec.yaml memory ceilings instead of recording skipped/not-run")
    r.add_argument("--out", default=None, help="JSONL file to append rows to (default results/_raw/<run_id>.jsonl)")
    s = sub.add_parser("status")
    s.add_argument("run_id")
    s.add_argument("--out", default=None)
    a = ap.parse_args()

    if a.cmd == "info":
        print(json.dumps(call("GET", "/api/info"), indent=2))
        return
    if a.cmd == "run":
        body = {"track": a.track, "engines": a.engines.split(","), "datasets": a.datasets.split(","),
                "queries": [q for q in a.queries.split(",") if q], "runs": a.runs, "timeout_s": a.timeout_s,
                "mem_limit_mb": a.mem_limit_mb, "respect_ceilings": not a.no_respect_ceilings}
        started = call("POST", "/api/runs", json=body)
        run_id = started["run_id"]
        print(f"started run {run_id}")
    else:
        run_id = a.run_id
    out = Path(a.out) if a.out else ROOT / "results" / "_raw" / f"{run_id}.jsonl"
    if out.exists():
        out.unlink()
    st = wait(run_id, out)
    print(json.dumps({k: v for k, v in st.items() if k not in ("rows", "log")}, indent=2))
    print(f"rows saved to {out}")


if __name__ == "__main__":
    main()
