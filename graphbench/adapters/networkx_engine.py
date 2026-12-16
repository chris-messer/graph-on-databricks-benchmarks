"""NetworkX: an in-memory Python graph (MultiDiGraph) built from the dataset's typed Parquet files.

NetworkX has no query language, so each spec query has a hand-written Python equivalent below. They
follow Cypher semantics (a path never reuses a relationship) and serve as the cross-check reference.
"""
from __future__ import annotations

import time
from collections import defaultdict, deque

from .. import compute, datasets
from .base import Adapter, RunResult


def _edges(G, n, etype: str, direction: str):
    """(neighbour, edge key, attrs) for edges of one type at n. direction: out, in, both."""
    if direction in ("out", "both"):
        for _, v, k, d in G.out_edges(n, keys=True, data=True):
            if d["type"] == etype:
                yield v, (n, v, k), d
    if direction in ("in", "both"):
        for u, _, k, d in G.in_edges(n, keys=True, data=True):
            if d["type"] == etype:
                yield u, (u, n, k), d


def q1_one_hop(G, by_label):
    pairs = [(u, v) for u, v, d in G.edges(data=True)
             if d["type"] == "SUPPLIES" and G.nodes[u]["label"] == "Supplier" and G.nodes[v]["label"] == "Part"]
    pairs.sort()
    return [{"s": u, "p": v} for u, v in pairs[:300]]


def q2_topk_then_match(G, by_label):
    totals = {}
    for c in by_label["Customer"]:
        units = [d.get("units_ytd") for v, _, d in _edges(G, c, "ORDERS", "out") if G.nodes[v]["label"] == "Product"]
        if units:
            totals[c] = sum(u for u in units if u is not None)
    top = sorted(totals.items(), key=lambda kv: (-kv[1], kv[0]))[:10]
    rows = []
    for c, total in top:
        for p, _, _ in _edges(G, c, "ORDERS", "out"):
            if G.nodes[p]["label"] == "Product":
                rows.append({"c": c, "p": p, "total_units": total})
    rows.sort(key=lambda r: -r["total_units"])
    return rows[:300]


def q3_three_hop(G, by_label):
    out = []
    for s in sorted(by_label["Supplier"]):
        parts = sorted(v for v, _, _ in _edges(G, s, "SUPPLIES", "out") if G.nodes[v]["label"] == "Part")
        for pt in parts:
            prods = sorted(v for v, _, _ in _edges(G, pt, "USED_IN", "out") if G.nodes[v]["label"] == "Product")
            for pr in prods:
                custs = sorted(u for u, _, _ in _edges(G, pr, "ORDERS", "in") if G.nodes[u]["label"] == "Customer")
                for c in custs:
                    out.append({"supplier_id": s, "part_id": pt, "product_id": pr, "customer_id": c})
                    if len(out) == 300:
                        return out
    return out


def q4_vlp_bounded(G, by_label):
    start = "PLT-01"
    dist = {start: 0}
    queue = deque([start])
    while queue:
        n = queue.popleft()
        if dist[n] == 4:
            continue
        for m in set(G.successors(n)) | set(G.predecessors(n)):
            if m not in dist:
                dist[m] = dist[n] + 1
                queue.append(m)
    parts = sorted(n for n, d in dist.items() if 1 <= d <= 4 and G.nodes[n]["label"] == "Part")
    return [{"part_id": p} for p in parts]


def q5_vlp_unbounded(G, by_label):
    start = "PLT-01"
    rows = []
    used: set = set()

    def walk(n, depth):
        for m, key, _ in _edges(G, n, "MADE_AT", "both"):
            if key in used:
                continue
            used.add(key)
            rows.append({"node_id": m, "hops": depth + 1})
            walk(m, depth + 1)
            used.discard(key)

    walk(start, 0)
    rows.sort(key=lambda r: (r["hops"], r["node_id"]))
    return rows


def q6_point_two_hop(G, by_label):
    sups = set()
    if "PRD-001" in G:
        for pt, _, _ in _edges(G, "PRD-001", "USED_IN", "in"):
            if G.nodes[pt]["label"] != "Part":
                continue
            for s, _, _ in _edges(G, pt, "SUPPLIES", "in"):
                if G.nodes[s]["label"] == "Supplier":
                    sups.add(s)
    return [{"supplier_id": s} for s in sorted(sups)]


def q7_single_sourced_critical(G, by_label):
    out = []
    for pt in by_label["Part"]:
        if G.nodes[pt].get("critical") is not True:
            continue
        n = sum(1 for s, _, _ in _edges(G, pt, "SUPPLIES", "in") if G.nodes[s]["label"] == "Supplier")
        if n == 1:
            out.append(pt)
    return [{"part_id": p} for p in sorted(out)]


QUERIES = {f.__name__: f for f in (q1_one_hop, q2_topk_then_match, q3_three_hop, q4_vlp_bounded,
                                   q5_vlp_unbounded, q6_point_two_hop, q7_single_sourced_critical)}


class NetworkXLocal(Adapter):
    name = "networkx_local"
    product = "NetworkX"
    license = "BSD-3-Clause"
    supported_queries = set(QUERIES)
    in_process = True

    def __init__(self):
        self.G = None
        self.by_label = None

    def version(self) -> str:
        import networkx

        return networkx.__version__

    def compute(self) -> dict:
        return compute.local_descriptor()

    supports_reload = True

    def setup(self, dataset: str) -> dict:
        dl = datasets.ensure_local(dataset, ("nodes.parquet", "edges.parquet"))
        self.dataset = dataset
        return {"download_ms": round(sum(dl.values()), 1), **self._load()}

    def reload(self) -> dict:
        """Build a second graph while the first is still referenced, then swap, as an app does on reload."""
        old = self.G
        m = self._load()
        del old
        return {**m, "mode": "swap"}

    def _load(self) -> dict:
        import networkx as nx

        t0 = time.perf_counter()
        nodes, edges = datasets.read_rows(datasets.dataset_dir(self.dataset))
        read_ms = self.now_ms(t0)
        G = nx.MultiDiGraph()
        by_label = defaultdict(list)
        for n in nodes:
            G.add_node(n["id"], label=n["label"], **n["props"])
            by_label[n["label"]].append(n["id"])
        G.add_edges_from((e["src"], e["dst"], {"type": e["type"], **e["props"]}) for e in edges)
        del nodes, edges
        self.G, self.by_label = G, dict(by_label)
        return {"read_ms": read_ms, "load_ms": self.now_ms(t0),
                "nodes": G.number_of_nodes(), "edges": G.number_of_edges()}

    def run(self, query: dict) -> RunResult:
        fn = QUERIES[query["id"]]
        t0 = time.perf_counter()
        rows = fn(self.G, self.by_label)
        ms = self.now_ms(t0)
        return RunResult(rows=rows, e2e_ms=ms, engine_ms=ms)

    def teardown(self) -> None:
        self.G = None


class NetworkXDatabricksApp(NetworkXLocal):
    name = "networkx_databricks_app"
