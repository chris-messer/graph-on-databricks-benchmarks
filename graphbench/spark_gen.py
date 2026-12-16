"""Spark versions of datasets.generate(): the same seeded rows, produced by Spark tasks instead of one process.

Per-cluster nodes and edges are independent (seed + cluster index), so each Spark task generates a range of
clusters. The cross-cluster edges come from one sequential random stream over all clusters, so a single task
replays it exactly as datasets.generate() does. The result is the same multiset of rows as the laptop generator.

The functions here only use the standard library, graph_schema constants and supply_chain.generate, so a job can
ship them to Spark workers by value (cloudpickle.register_pickle_by_value) without installing the package.
"""
from __future__ import annotations

import random
from datetime import date, timedelta

from .graph_schema import EDGE_COLUMNS, NODE_COLUMNS
from .supply_chain import generate as cluster_generate

CROSS_SEED_SALT = 7_919
_SPARK_TYPES = {"string": "string", "int": "int", "bigint": "bigint", "double": "double", "boolean": "boolean"}


def ddl(columns: list[tuple[str, str]]) -> str:
    return ", ".join(f"`{c}` {_SPARK_TYPES[t]}" for c, t in columns)


def _arrow_schema(columns):
    import pyarrow as pa

    m = {"string": pa.string(), "int": pa.int32(), "bigint": pa.int64(), "double": pa.float64(),
         "boolean": pa.bool_()}
    return pa.schema([(c, m[t]) for c, t in columns])


def _suffix(c: int) -> str:
    return "" if c == 0 else f".k{c:04d}"


def _node_batch(rows: list[dict], schema):
    import pyarrow as pa

    return pa.RecordBatch.from_pydict(
        {c: [r["label"] if c == "label" else r["props"].get(c) for r in rows] for c, _ in NODE_COLUMNS}, schema=schema)


def _edge_batch(rows: list[dict], schema):
    import pyarrow as pa

    return pa.RecordBatch.from_pydict(
        {c: [r[c] if c in ("src", "dst", "type") else r["props"].get(c) for r in rows] for c, _ in EDGE_COLUMNS},
        schema=schema)


def cluster_nodes(seed: int):
    """mapInArrow function: cluster ids in, node rows out."""
    def fn(batches):
        schema = _arrow_schema(NODE_COLUMNS)
        for b in batches:
            for c in b.column("id").to_pylist():
                n_c, _ = cluster_generate(seed + c)
                sfx = _suffix(c)
                rows = [{"label": n["label"], "props": dict(n["props"], id=n["id"] + sfx)} for n in n_c]
                yield _node_batch(rows, schema)
    return fn


def cluster_edges(seed: int):
    """mapInArrow function: cluster ids in, within-cluster edge rows out."""
    def fn(batches):
        schema = _arrow_schema(EDGE_COLUMNS)
        for b in batches:
            for c in b.column("id").to_pylist():
                _, e_c = cluster_generate(seed + c)
                sfx = _suffix(c)
                rows = [{"src": e["src"] + sfx, "dst": e["dst"] + sfx, "type": e["type"], "props": e["props"]}
                        for e in e_c]
                yield _edge_batch(rows, schema)
    return fn


def cross_edges(seed: int, clusters: int, batch_rows: int = 200_000):
    """mapInArrow function for a single one-row input: replays the cross-cluster random stream."""
    def fn(batches):
        for _ in batches:
            pass
        schema = _arrow_schema(EDGE_COLUMNS)
        if clusters <= 1:
            return
        by_cluster: list[dict[str, list[str]]] = []
        for c in range(clusters):
            n_c, _ = cluster_generate(seed + c)
            sfx = _suffix(c)
            ids: dict[str, list[str]] = {}
            for n in n_c:
                nid = n["id"] + sfx
                key = n["label"]
                if key == "Supplier" and n["props"].get("tier") == 1:
                    ids.setdefault("Tier1", []).append(nid)
                if key in ("Customer", "Product", "Part", "Plant", "DistributionCenter"):
                    ids.setdefault(key, []).append(nid)
            by_cluster.append(ids)
        rnd = random.Random(seed * CROSS_SEED_SALT)
        start = date(2026, 1, 1)

        def other(c: int) -> dict[str, list[str]]:
            o = rnd.randrange(clusters - 1)
            return by_cluster[o + 1 if o >= c else o]

        buf: list[dict] = []
        for c, ids in enumerate(by_cluster):
            for cid in ids["Customer"]:
                if rnd.random() < 0.2:
                    buf.append({"src": cid, "dst": rnd.choice(other(c)["Product"]), "type": "ORDERS",
                                "props": {"units_ytd": rnd.randint(10, 5000), "orders_ytd": rnd.randint(1, 60),
                                          "last_order_date": str(start + timedelta(days=rnd.randint(0, 330)))}})
            for pid in ids["Part"]:
                if rnd.random() < 0.1:
                    buf.append({"src": rnd.choice(other(c)["Tier1"]), "dst": pid, "type": "SUPPLIES",
                                "props": {"unit_price": round(rnd.uniform(0.8, 1.3) * 10, 2),
                                          "lead_time_days": rnd.randint(5, 90), "share_pct": 25.0}})
            for plid in ids["Plant"]:
                buf.append({"src": plid, "dst": rnd.choice(other(c)["DistributionCenter"]), "type": "SHIPS_TO",
                            "props": {"mode": rnd.choice(["truck", "rail", "ocean", "intermodal"]),
                                      "transit_days": rnd.randint(1, 28)}})
            if len(buf) >= batch_rows:
                yield _edge_batch(buf, schema)
                buf = []
        if buf:
            yield _edge_batch(buf, schema)
    return fn
