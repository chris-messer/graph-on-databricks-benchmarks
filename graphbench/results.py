"""The results format: one JSON object per line, one line per (engine, dataset, query, run).

Setup rows (phase=setup, query_id=null) carry load/open time and memory after loading. The JSON schema is
benchmarks/results.schema.json. scrub() removes anything workspace-specific before results are committed.
"""
from __future__ import annotations

import json
import re
import threading
from datetime import datetime, timezone
from pathlib import Path

from . import RESULTS_SCHEMA_VERSION

SCHEMA_PATH = Path(__file__).resolve().parent.parent / "benchmarks" / "results.schema.json"
STATUSES = ("ok", "unsupported", "translate_error", "error", "timeout", "oom", "skipped")

_lock = threading.Lock()


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def base_row(**kw) -> dict:
    row = {
        "schema_version": RESULTS_SCHEMA_VERSION,
        "run_id": None, "spec_version": None,
        "engine": None, "engine_version": None,
        "dataset": None, "scale": None,
        "phase": "query", "query_id": None, "query_category": None,
        "run_index": None, "run_kind": None,
        "status": None, "error": None,
        "rows": None, "result_hash": None, "correct": None, "correctness_flag": None,
        "correctness_detail": None, "known_issue": None,
        "engine_ms": None, "e2e_ms": None, "translate_ms": None,
        "peak_rss_mb": None, "rss_mb": None,
        "compute": None, "client": None,
        "metrics": None,
        "timestamp": now_iso(),
    }
    row.update(kw)
    return row


def append(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with _lock, open(path, "a") as f:
        for r in rows:
            f.write(json.dumps(r, default=str) + "\n")
        f.flush()


def read(path: Path) -> list[dict]:
    with open(path) as f:
        return [json.loads(line) for line in f if line.strip()]


# ---------------------------------------------------------------- public-repo hygiene
_PATTERNS = [
    re.compile(r"https?://[^\s\"']*(databricks|azuredatabricks|databricksapps)[^\s\"']*", re.I),
    re.compile(r"[\w.-]+\.(cloud\.databricks\.com|azuredatabricks\.net|gcp\.databricks\.com|databricksapps\.com)", re.I),
    re.compile(r"/sql/1\.0/warehouses/\w+"),
    re.compile(r"\bdapi[0-9a-f]{20,}\b"),
    re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b"),
    re.compile(r"(?<![0-9A-Za-z.])(?=[0-9]*[a-f])[0-9a-f]{16}(?![0-9A-Za-z])"),
    re.compile(r"[\w.+-]+@[\w-]+\.[\w.]+"),
]
_DROP_KEYS = {"warehouse_id", "warehouse_name", "host", "workspace_id", "app_url", "app_name", "statement_id",
              "statement_ids", "user", "user_name", "service_principal"}


def _scrub_value(v):
    if isinstance(v, dict):
        return {k: _scrub_value(x) for k, x in v.items() if k not in _DROP_KEYS}
    if isinstance(v, list):
        return [_scrub_value(x) for x in v]
    if isinstance(v, str):
        for p in _PATTERNS:
            v = p.sub("[redacted]", v)
    return v


def scrub(row: dict) -> dict:
    return _scrub_value(row)
