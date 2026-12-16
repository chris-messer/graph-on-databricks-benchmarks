"""Durable result rows for the benchmark-runner apps: one Delta row per JSONL row, written as soon as it exists.

The app's child processes append rows to a local JSONL file (graphbench/results.py). A Persister thread in the
app tails that file and, every couple of seconds, inserts the new rows into the Delta table
<catalog>.<schema>.app_bench_results through the app's SQL warehouse (Statement Execution API, as the app's
service principal) and uploads the JSONL file to the volume as a second copy. A stopped app or a lost client
therefore loses at most the last few seconds of rows.
"""
from __future__ import annotations

import hashlib
import io
import json
import os
import threading
import time
from pathlib import Path

from . import compute, results

TABLE_NAME = "app_bench_results"

# (name, Delta type) in table order; the insert parses one JSON array parameter with this schema
COLUMNS = [
    ("run_tag", "STRING"), ("ladder_id", "STRING"), ("run_id", "STRING"),
    ("app_compute_size", "STRING"), ("memory_limit_mb", "DOUBLE"), ("cpu_quota", "DOUBLE"),
    ("track", "STRING"), ("engine", "STRING"), ("engine_version", "STRING"),
    ("dataset", "STRING"), ("nodes", "BIGINT"), ("edges", "BIGINT"),
    ("phase", "STRING"), ("query_id", "STRING"), ("run_index", "INT"), ("run_kind", "STRING"),
    ("status", "STRING"), ("raw_status", "STRING"), ("correct", "BOOLEAN"), ("correctness_flag", "STRING"),
    ("correctness_basis", "STRING"), ("rows", "BIGINT"), ("result_hash", "STRING"),
    ("e2e_ms", "DOUBLE"), ("engine_ms", "DOUBLE"), ("peak_rss_mb", "DOUBLE"), ("rss_mb", "DOUBLE"),
    ("error", "STRING"), ("known_issue", "STRING"), ("row_uid", "STRING"), ("written_at", "TIMESTAMP"),
    ("row_json", "STRING"),
]
STATUSES = ("ok", "oom", "timeout", "error", "wrong", "not_run_oom", "unsupported", "translate_error")


def table() -> str:
    from .warehouse import catalog_schema

    c, s = catalog_schema()
    return f"{c}.{s}.{TABLE_NAME}"


def create_sql(name: str) -> str:
    cols = ", ".join(f"{c} {t}" for c, t in COLUMNS)
    return f"CREATE TABLE IF NOT EXISTS {name} ({cols}) COMMENT 'Benchmark-runner app result rows, one per JSONL row'"


def _basis(track: str, row: dict) -> str:
    if row.get("correct") is None:
        return "unverified"
    if track == "analysis":
        return "networkx_reference"
    if (row.get("correctness_detail") or {}).get("checked_against") or \
            str(row.get("correctness_flag") or "").endswith("_with_prograph"):
        return "prograph_cross_check"
    return "expected_answers"


def _status(row: dict) -> str:
    raw = row.get("status")
    if raw == "ok" and row.get("correct") is False:
        return "wrong"
    if raw == "skipped" and str(row.get("error") or "").startswith("not run: out of memory"):
        return "not_run_oom"
    return raw


def flatten(row: dict, run_tag: str, ladder_id: str | None, track: str) -> dict:
    client = row.get("client") or {}
    scale = row.get("scale") or {}
    uid = hashlib.sha256(json.dumps([run_tag, row.get("run_id"), row.get("engine"), row.get("dataset"),
                                     row.get("phase"), row.get("query_id"), row.get("run_index"),
                                     row.get("timestamp")], default=str).encode()).hexdigest()[:24]
    return {
        "run_tag": run_tag, "ladder_id": ladder_id, "run_id": row.get("run_id"),
        "app_compute_size": client.get("app_compute_size"), "memory_limit_mb": client.get("memory_limit_mb"),
        "cpu_quota": client.get("cpu_quota"),
        "track": track, "engine": row.get("engine"), "engine_version": row.get("engine_version"),
        "dataset": row.get("dataset"), "nodes": scale.get("nodes"), "edges": scale.get("edges"),
        "phase": row.get("phase"), "query_id": row.get("query_id"), "run_index": row.get("run_index"),
        "run_kind": row.get("run_kind"), "status": _status(row), "raw_status": row.get("status"),
        "correct": row.get("correct"), "correctness_flag": row.get("correctness_flag"),
        "correctness_basis": _basis(track, row), "rows": row.get("rows"), "result_hash": row.get("result_hash"),
        "e2e_ms": row.get("e2e_ms"), "engine_ms": row.get("engine_ms"), "peak_rss_mb": row.get("peak_rss_mb"),
        "rss_mb": row.get("rss_mb"), "error": (row.get("error") or None) and str(row["error"])[:4000],
        "known_issue": row.get("known_issue"), "row_uid": uid,
        "written_at": results.now_iso().replace("T", " ").rstrip("Z"),
        "row_json": json.dumps(row, default=str),
    }


def insert(flat_rows: list[dict], warehouse_id: str, name: str | None = None) -> None:
    """Append rows with one statement; row_uid makes a retried batch idempotent."""
    if not flat_rows:
        return
    from databricks.sdk.service.sql import StatementParameterListItem, StatementState

    from .warehouse import workspace_client

    name = name or table()
    schema = "ARRAY<STRUCT<" + ", ".join(f"{c}: {t}" for c, t in COLUMNS) + ">>"
    cols = ", ".join(c for c, _ in COLUMNS)
    sql = (f"MERGE INTO {name} t USING (SELECT r.* FROM (SELECT explode(from_json(:rows, '{schema}')) AS r)) s "
           f"ON t.row_uid = s.row_uid WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({cols})")
    w = workspace_client()
    resp = w.statement_execution.execute_statement(
        statement=sql, warehouse_id=warehouse_id, wait_timeout="50s",
        parameters=[StatementParameterListItem(name="rows", value=json.dumps(flat_rows, default=str))])
    st = resp.status
    while st.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(2)
        resp = w.statement_execution.get_statement(resp.statement_id)
        st = resp.status
    if st.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"insert {st.state}: {st.error.message if st.error else ''}"[:500])


class Persister:
    """Tail one local JSONL file and persist new rows to Delta and the volume until stopped."""

    def __init__(self, path: Path, run_tag: str, ladder_id: str | None, track_of, volume_key: str,
                 every_s: float = 2.0):
        self.path, self.run_tag, self.ladder_id, self.track_of = path, run_tag, ladder_id, track_of
        self.volume_key, self.every_s = volume_key, every_s
        self.offset, self.pending, self.persisted, self.errors = 0, [], 0, []
        self._uploaded_offset = 0
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._thread = threading.Thread(target=self._loop, daemon=True)

    def start(self) -> "Persister":
        self._thread.start()
        return self

    def _read_new(self) -> None:
        if not self.path.exists():
            return
        with open(self.path) as f:
            f.seek(self.offset)
            chunk = f.read()
        end = chunk.rfind("\n") + 1  # only whole lines; a partial line is read next time
        if end <= 0:
            return
        self.offset += len(chunk[:end].encode())
        for line in chunk[:end].splitlines():
            if line.strip():
                r = json.loads(line)
                self.pending.append(flatten(r, self.run_tag, self.ladder_id, self.track_of(r)))

    def flush(self) -> None:
        with self._lock:
            self._read_new()
            if self.pending:
                try:
                    insert(self.pending, os.environ["GRAPHBENCH_WAREHOUSE_ID"])
                    self.persisted += len(self.pending)
                    self.pending = []
                except Exception as e:  # kept in pending and retried on the next tick
                    self.errors = (self.errors + [f"{type(e).__name__}: {e}"[:300]])[-5:]
            if self.offset != self._uploaded_offset:
                self._upload()
                self._uploaded_offset = self.offset

    def _upload(self) -> None:
        vol = os.environ.get("GRAPHBENCH_VOLUME")
        if not vol or not self.path.exists():
            return
        try:
            from .warehouse import workspace_client

            workspace_client().files.upload(f"{vol}/{self.volume_key}", io.BytesIO(self.path.read_bytes()),
                                            overwrite=True)
        except Exception as e:
            self.errors = (self.errors + [f"volume upload {type(e).__name__}: {e}"[:300]])[-5:]

    def _loop(self) -> None:
        while not self._stop.wait(self.every_s):
            self.flush()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=30)
        for _ in range(5):
            self.flush()
            if not self.pending:
                break
            time.sleep(5)


def memory_limit_mb() -> float | None:
    return compute.cgroup_memory_limit_mb() or compute.total_memory_mb()
