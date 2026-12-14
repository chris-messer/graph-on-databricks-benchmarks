"""gsql2rsql: transpiles openCypher to Databricks SQL (recursive CTEs for variable-length paths),
executed on a SQL warehouse through databricks-sql-connector.
"""
from __future__ import annotations

import os
import time

from .. import warehouse
from ..graph_schema import EDGE_COLUMNS, EDGE_TYPES, NODE_COLUMNS, NODE_LABELS, table_names
from .base import Adapter, RunResult, TranslateError

_PY = {"string": str, "int": int, "bigint": int, "double": float, "boolean": bool}


class Gsql2rsqlWarehouse(Adapter):
    name = "gsql2rsql_warehouse"
    product = "gsql2rsql"
    license = "MIT"
    deferred_engine_time = True
    known_issues = {
        "q5_vlp_unbounded": "gsql2rsql 0.12.2 silently caps unbounded variable-length paths at 10 hops "
                            "(it injects depth < 10 into the recursive CTE).",
        "q2_topk_then_match": "WITH-aggregate-ORDER BY-LIMIT followed by MATCH fails in the column resolver.",
    }

    def __init__(self):
        self.conn = None
        self.ctx = None

    def version(self) -> str:
        import importlib.metadata as md

        return md.version("gsql2rsql")

    def compute(self) -> dict:
        return warehouse.descriptor()

    def setup(self, dataset: str) -> dict:
        from gsql2rsql import GraphContext

        catalog, schema = warehouse.catalog_schema()
        nodes_t, edges_t = table_names(catalog, schema, dataset)
        t0 = time.perf_counter()
        self.ctx = GraphContext(
            nodes_table=nodes_t, edges_table=edges_t,
            node_type_col="label", edge_type_col="type", node_id_col="id",
            edge_src_col="src", edge_dst_col="dst",
            extra_node_attrs={c: _PY[t] for c, t in NODE_COLUMNS if c not in ("id", "label")},
            extra_edge_attrs={c: _PY[t] for c, t in EDGE_COLUMNS if c not in ("src", "dst", "type")},
        )
        self.ctx.set_types(node_types=NODE_LABELS, edge_types=list(EDGE_TYPES))
        self.conn = warehouse.connect()
        with self.conn.cursor() as cur:
            cur.execute("SET use_cached_result = false")
            cur.execute(f"SET STATEMENT_TIMEOUT = {int(float(os.environ.get('GRAPHBENCH_TIMEOUT_S', '300')))}")
            cur.execute(f"SELECT count(*) FROM {nodes_t}")
            nodes = cur.fetchone()[0]
            cur.execute(f"SELECT count(*) FROM {edges_t}")
            edges = cur.fetchone()[0]
        return {"load_ms": self.now_ms(t0), "nodes": nodes, "edges": edges}

    def run(self, query: dict) -> RunResult:
        t0 = time.perf_counter()
        try:
            sql = self.ctx.transpile(query["cypher"])
        except ImportError:
            raise
        except Exception as e:
            raise TranslateError(f"{type(e).__name__}: {e}") from e
        translate_ms = self.now_ms(t0)
        with self.conn.cursor() as cur:
            cur.execute(sql)
            raw = cur.fetchall()
        rows = [r.asDict() if hasattr(r, "asDict") else dict(r) for r in raw]
        return RunResult(rows=rows, e2e_ms=self.now_ms(t0), translate_ms=translate_ms,
                         extra={"sql_chars": len(sql), "statements": 1})

    def teardown(self) -> None:
        if self.conn is not None:
            self.conn.close()
            self.conn = None
