#!/usr/bin/env python
"""Recompute warehouse server time (engine_ms) for warehouse-adapter rows from query history, in place.

Uses metrics.client_window when present, otherwise reconstructs the window as [timestamp - e2e_ms, timestamp]
(the row timestamp is written right after the run). Rows whose client was the Databricks App are matched
against the app service principal's statements. Needs permission to read that principal's query history.

    python scripts/resolve_server_times.py results/_raw/app-medium-A.jsonl
"""
from __future__ import annotations

import json
import os
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from graphbench import results, warehouse  # noqa: E402

APP_NAME = os.environ.get("GRAPHBENCH_APP_NAME", "graph-bench-runner")


def _window(r: dict) -> tuple[float, float] | None:
    cw = (r.get("metrics") or {}).get("client_window")
    if cw:
        return tuple(cw)
    if r.get("e2e_ms") is None:
        return None
    ts = datetime.strptime(r["timestamp"], "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc).timestamp()
    return ts - r["e2e_ms"] / 1000.0, ts


def app_sp_user_id() -> int:
    w = warehouse.workspace_client()
    client_id = w.apps.get(APP_NAME).service_principal_client_id
    sp = next(iter(w.service_principals.list(filter=f'applicationId eq "{client_id}"')))
    return int(sp.id)


def main():
    for f in sys.argv[1:]:
        path = Path(f)
        rows = results.read(path)
        groups = defaultdict(list)
        for i, r in enumerate(rows):
            if (r.get("compute") or {}).get("location") == "sql_warehouse" and r["phase"] == "query" \
                    and r["status"] == "ok":
                groups[(r["run_id"], r["engine"], r["dataset"], r["client"]["location"])].append(i)
        sp_id = None
        for (run_id, engine, ds, loc), idx in groups.items():
            if loc == "databricks_app":
                sp_id = sp_id or app_sp_user_id()
                uid = sp_id
            else:
                uid = None
            wins = [_window(rows[i]) for i in idx]
            st = warehouse.server_times(wins, wait_s=5, user_id=uid)
            fixed = 0
            for i, w, s in zip(idx, wins, st):
                rows[i]["metrics"] = {**(rows[i]["metrics"] or {}), "client_window": [round(x, 3) for x in w]}
                rows[i]["metrics"]["server"] = s
                rows[i]["engine_ms"] = s["total_time_ms"] if s else None
                fixed += s is not None
            print(f"{path.name} {engine} {ds} ({loc}): {fixed}/{len(idx)} runs matched")
        with open(path, "w") as fh:
            for r in rows:
                fh.write(json.dumps(r) + "\n")


if __name__ == "__main__":
    main()
