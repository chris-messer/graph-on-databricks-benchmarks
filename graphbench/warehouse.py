"""Databricks SQL warehouse helpers shared by the warehouse adapters.

The workspace host and warehouse come from the environment at run time, never from the repo:
- locally: the CLI profile in DATABRICKS_CONFIG_PROFILE (default messer-sandbox), and the warehouse in
  GRAPHBENCH_WAREHOUSE_ID or, if unset, looked up by GRAPHBENCH_WAREHOUSE_NAME;
- in the Databricks App: the app's service principal and the sql-warehouse app resource.
"""
from __future__ import annotations

import functools
import logging
import os
import time

from .compute import is_databricks_app, is_databricks_job

logging.getLogger("databricks.sql").setLevel(logging.ERROR)

if "/opt/homebrew/bin" not in os.environ.get("PATH", ""):
    os.environ["PATH"] = "/opt/homebrew/bin:" + os.environ.get("PATH", "")

DEFAULT_WAREHOUSE_NAME = "Serverless Starter Warehouse"


@functools.lru_cache(maxsize=1)
def workspace_client():
    from databricks.sdk import WorkspaceClient

    if is_databricks_app() or is_databricks_job():
        return WorkspaceClient()
    return WorkspaceClient(profile=os.environ.get("DATABRICKS_CONFIG_PROFILE", "messer-sandbox"))


@functools.lru_cache(maxsize=1)
def warehouse_id() -> str:
    wid = os.environ.get("GRAPHBENCH_WAREHOUSE_ID")
    if wid:
        return wid
    name = os.environ.get("GRAPHBENCH_WAREHOUSE_NAME", DEFAULT_WAREHOUSE_NAME)
    for w in workspace_client().warehouses.list():
        if w.name == name:
            return w.id
    raise RuntimeError(f"no SQL warehouse named {name!r}; set GRAPHBENCH_WAREHOUSE_ID")


def catalog_schema() -> tuple[str, str]:
    return (os.environ.get("GRAPHBENCH_CATALOG", "messer_sandbox_catalog"),
            os.environ.get("GRAPHBENCH_SCHEMA", "graph_bench"))


def connect():
    from databricks import sql as dbsql

    w = workspace_client()
    host = w.config.host.replace("https://", "").rstrip("/")
    return dbsql.connect(server_hostname=host, http_path=f"/sql/1.0/warehouses/{warehouse_id()}",
                         credentials_provider=lambda: w.config.authenticate)


def execute(sql: str, conn=None):
    own = conn is None
    conn = conn or connect()
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            try:
                return cur.fetchall()
            except Exception:
                return []
    finally:
        if own:
            conn.close()


@functools.lru_cache(maxsize=1)
def descriptor() -> dict:
    """Generic warehouse facts only: size, type, serverless flag, channel and engine version. No IDs."""
    w = workspace_client().warehouses.get(warehouse_id())
    d = {
        "location": "sql_warehouse",
        "warehouse_size": w.cluster_size,
        "serverless": bool(w.enable_serverless_compute),
        "warehouse_type": getattr(w.warehouse_type, "value", str(w.warehouse_type)),
        "channel": getattr(getattr(w.channel, "name", None), "value", None) if w.channel else None,
        "min_clusters": w.min_num_clusters,
        "max_clusters": w.max_num_clusters,
    }
    try:
        d["engine_version"] = execute("SELECT version()")[0][0].split()[0]
    except Exception:
        d["engine_version"] = None
    return d


@functools.lru_cache(maxsize=1)
def current_user_id() -> int:
    return int(workspace_client().current_user.me().id)


def server_times(windows: list[tuple[float, float]], expected_min: int | None = None,
                 wait_s: float = 150.0, user_id: int | None = None,
                 client_app_substr: str = "SQL Connector for Python") -> list[dict | None]:
    """Server-side time for each client-side run window, from query history.

    Each window is (start_epoch_s, end_epoch_s) of one run; runs are sequential. Every statement issued by
    the principal's SQL connector on this warehouse is attributed to exactly one run: the window containing its start time,
    or else the nearest window within 2 s. Their total_time_ms (warehouse time excluding result fetch) is
    summed. Query history lags a few seconds, so this polls.
    """
    from databricks.sdk.service.sql import QueryFilter, TimeRange

    if not windows:
        return []
    w = workspace_client()
    lo = int(min(s for s, _ in windows) * 1000) - 2000
    hi = int(max(e for _, e in windows) * 1000) + 2000
    expected_min = expected_min if expected_min is not None else len(windows)
    deadline = time.time() + wait_s
    while True:
        found = []
        flt = QueryFilter(warehouse_ids=[warehouse_id()], user_ids=[user_id or current_user_id()],
                          query_start_time_range=TimeRange(start_time_ms=lo, end_time_ms=hi))
        token = None
        while True:
            resp = w.query_history.list(filter_by=flt, include_metrics=True, max_results=1000, page_token=token)
            found.extend(resp.res or [])
            token = resp.next_page_token if resp.has_next_page else None
            if not token:
                break
        # Only the adapters' own statements: other clients of the same principal (CLI, notebooks) are
        # excluded, and the adapters disable the result cache, so cache hits are never theirs.
        has_app_attr = any(getattr(q, "client_application", None) is not None for q in found)
        finished = [
            q for q in found
            if q.metrics is not None and q.metrics.total_time_ms is not None
            and getattr(q.status, "value", str(q.status)) in ("FINISHED", "FAILED", "CANCELED")
            and (
                not has_app_attr
                or client_app_substr in (getattr(q, "client_application", None) or "SQL Connector for Python")
            )
            and not q.metrics.result_from_cache
        ]
        if len(finished) >= expected_min or time.time() > deadline:
            if len(finished) < expected_min:
                sample = [
                    (
                        getattr(q.status, "value", str(q.status)),
                        q.metrics is None,
                        getattr(q.metrics, "total_time_ms", None) if q.metrics else None,
                        getattr(q, "client_application", None),
                        getattr(q.metrics, "result_from_cache", None) if q.metrics else None,
                    )
                    for q in found[:2]
                ]
                print(
                    f"WARN server_times timeout: found={len(found)} finished={len(finished)} "
                    f"expected={expected_min} uid={user_id or current_user_id()} "
                    f"app_substr={client_app_substr!r} lo={lo} hi={hi} sample={sample}",
                    flush=True,
                )
            break
        time.sleep(5)
    bounds = [(s * 1000, e * 1000) for s, e in windows]
    assigned: list[list] = [[] for _ in windows]
    for q in finished:
        t = q.query_start_time_ms
        if t < bounds[0][0] - 20:  # setup statements (SET, counts, metadata reads) issued before the first run
            continue
        inside = [i for i, (s, e) in enumerate(bounds) if s <= t < e]
        if inside:
            assigned[inside[0]].append(q)
            continue
        dist, i = min((min(abs(t - s), abs(t - e)), i) for i, (s, e) in enumerate(bounds))
        if dist <= 2000:
            assigned[i].append(q)
    out: list[dict | None] = []
    for hits in assigned:
        if not hits:
            out.append(None)
            continue
        srv = {
            "statements": len(hits),
            "total_time_ms": float(sum(q.metrics.total_time_ms for q in hits)),
            "execution_time_ms": float(sum(q.metrics.execution_time_ms or 0 for q in hits)),
            "compilation_time_ms": float(sum(q.metrics.compilation_time_ms or 0 for q in hits)),
            "result_from_cache": any(bool(q.metrics.result_from_cache) for q in hits),
        }
        for attr in ("rows_read_count", "rows_produced_count", "read_bytes", "read_files_bytes",
                     "read_files_count", "pruned_files_count", "pruned_bytes", "network_sent_bytes",
                     "spill_to_disk_bytes", "task_total_time_ms", "photon_total_time_ms"):
            vals = [getattr(q.metrics, attr, None) for q in hits]
            if any(v is not None for v in vals):
                srv[attr] = int(sum(v or 0 for v in vals))
        out.append(srv)
    return out
