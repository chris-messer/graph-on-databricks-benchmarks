"""prograph: a virtual knowledge graph engine. A YAML mapping turns tables into labels and relationship
types; each openCypher query becomes SQL run on a SQL warehouse (no data copied or loaded).
"""
from __future__ import annotations

import os
import subprocess
import sys
import time

import yaml

from .. import compute, warehouse
from ..graph_schema import EDGE_TYPES, LABEL_PROPS, NODE_LABELS, TYPE_PROPS, table_names
from .base import Adapter, RunResult, TranslateError

PROGRAPH_REQUIREMENT = "prograph==1.5.0"
PKG_DIR = os.environ.get("GRAPHBENCH_PKG_DIR", "/tmp/graphbench/pkgs")


def ensure_prograph():
    """Import prograph, installing it first inside a Databricks App.

    prograph 1.5.0 declares Requires-Python >=3.12, but the Apps runtime is Python 3.11, so pip skips it
    in requirements.txt. The code compiles and runs on 3.11, so the app installs it with
    --ignore-requires-python --no-deps (its dependencies are in requirements.txt).
    """
    if PKG_DIR not in sys.path:
        sys.path.insert(0, PKG_DIR)
    try:
        import prograph

        return prograph
    except ImportError:
        # serverless jobs pin pyarrow below prograph's declared >=20, so jobs install it the same way as the app
        if not (compute.is_databricks_app() or compute.is_databricks_job()):
            raise
    subprocess.run([sys.executable, "-m", "pip", "install", "--quiet", "--target", PKG_DIR, "--no-deps",
                    "--ignore-requires-python", PROGRAPH_REQUIREMENT], check=True)
    import importlib

    sys.path_importer_cache.pop(PKG_DIR, None)  # cached as missing if the folder did not exist yet
    importlib.invalidate_caches()
    import prograph

    return prograph


def build_mapping(nodes_table: str, edges_table: str) -> str:
    nodes = [{"label": label, "source": "nodes", "id_column": "id", "filter_predicate": {"label": label},
              "keys": "trusted", "properties": {p: p for p in LABEL_PROPS[label]}}
             for label in NODE_LABELS]
    rels = [{"type": t, "source": "edges", "filter_predicate": {"type": t},
             "start_node": {"label": s, "column": "src"}, "end_node": {"label": d, "column": "dst"},
             "properties": {p: p for p in TYPE_PROPS[t]}}
            for t, (s, d) in EDGE_TYPES.items()]
    cfg = {"version": "1.0", "graph": {"name": "supply_chain"},
           "sources": {"nodes": {"table": nodes_table}, "edges": {"table": edges_table}},
           "nodes": nodes, "relationships": rels}
    return yaml.safe_dump(cfg, sort_keys=False)


class PrographWarehouse(Adapter):
    name = "prograph_warehouse"
    product = "prograph"
    license = "Apache-2.0"
    deferred_engine_time = True
    known_issues = {
        "q4_vlp_bounded": "An untyped variable-length pattern expands to a union over every label/type pair: "
                          "very large SQL and slow execution.",
    }

    def __init__(self):
        self.conn = None
        self.engine = None

    def version(self) -> str:
        return ensure_prograph().__version__

    def compute(self) -> dict:
        return warehouse.descriptor()

    def setup(self, dataset: str) -> dict:
        ProGraph = ensure_prograph().ProGraph

        catalog, schema = warehouse.catalog_schema()
        nodes_t, edges_t = table_names(catalog, schema, dataset)
        t0 = time.perf_counter()
        self.conn = warehouse.connect()
        with self.conn.cursor() as cur:
            cur.execute("SET use_cached_result = false")
            cur.execute(f"SET STATEMENT_TIMEOUT = {int(float(os.environ.get('GRAPHBENCH_TIMEOUT_S', '300')))}")
        self.engine = ProGraph.from_yaml(build_mapping(nodes_t, edges_t), connection=self.conn,
                                         backend="databricks_sql")
        return {"load_ms": self.now_ms(t0), "startup_statements": len(self.engine.startup_statements or [])}

    def run(self, query: dict) -> RunResult:
        t0 = time.perf_counter()
        try:
            sql = self.engine.to_sql(query["cypher"], language="cypher")
        except ImportError:
            raise
        except Exception as e:
            raise TranslateError(f"{type(e).__name__}: {e}") from e
        translate_ms = self.now_ms(t0)
        t1 = time.perf_counter()
        rows = self.engine.execute(query["cypher"], language="cypher", return_type="list")
        return RunResult(rows=list(rows), e2e_ms=self.now_ms(t1), translate_ms=translate_ms,
                         extra={"sql_chars": len(sql), "statements": len(self.engine.last_statements or [])})

    def teardown(self) -> None:
        if self.conn is not None:
            self.conn.close()
            self.conn = None
