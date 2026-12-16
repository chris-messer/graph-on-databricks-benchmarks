"""Relate (relate-db), an embedded Cypher graph database, opened read-only from a .rl file.

relate_local opens data/<dataset>/graph.rl. relate_databricks_app is the same engine inside the
Databricks App container: it first downloads the .rl from the UC volume through the Files API
(the /Volumes FUSE mount is not available in Apps), then opens it.
"""
from __future__ import annotations

import os
import time

from .. import compute, datasets
from .base import Adapter, RunResult


class RelateLocal(Adapter):
    name = "relate_local"
    product = "Relate (relate-db)"
    license = "Apache-2.0"
    in_process = True

    def __init__(self):
        self.conn = None

    def version(self) -> str:
        import relate

        return getattr(relate, "__version__", "?")

    def compute(self) -> dict:
        d = compute.local_descriptor()
        d["relate_expression_memory_limit"] = os.environ.get("RELATE_EXPRESSION_MEMORY_LIMIT", "default (256 MB)")
        return d

    supports_reload = True

    def setup(self, dataset: str) -> dict:
        dl = datasets.ensure_local(dataset, ("graph.rl",))
        self.path = datasets.dataset_dir(dataset) / "graph.rl"
        m = self._open()
        return {"download_ms": dl.get("graph.rl", 0.0), **m, "file_mb": round(self.path.stat().st_size / 1e6, 1)}

    def _open(self) -> dict:
        import relate

        t0 = time.perf_counter()
        self.conn = relate.connect(str(self.path), read_only=True)
        self.conn.statement_timeout = float(os.environ.get("GRAPHBENCH_TIMEOUT_S", "300"))
        nodes = self.conn.execute("MATCH (n) RETURN count(n) AS c").fetchone()["c"]
        edges = self.conn.execute("MATCH ()-[r]->() RETURN count(r) AS c").fetchone()["c"]
        return {"load_ms": self.now_ms(t0), "nodes": nodes, "edges": edges}

    def reload(self) -> dict:
        """Swap in a fresh connection while the old one is still open, as an app does when it reloads."""
        old = self.conn
        m = self._open()
        old.close()
        return {**m, "mode": "swap"}

    def run(self, query: dict) -> RunResult:
        t0 = time.perf_counter()
        rows = [dict(r) for r in self.conn.execute(query["cypher"]).fetchall()]
        ms = self.now_ms(t0)
        return RunResult(rows=rows, e2e_ms=ms, engine_ms=ms)

    def teardown(self) -> None:
        if self.conn is not None:
            self.conn.close()
            self.conn = None


class RelateDatabricksApp(RelateLocal):
    name = "relate_databricks_app"
