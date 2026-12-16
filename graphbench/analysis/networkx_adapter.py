"""NetworkX analysis-track adapter (in-process Python graph algorithms).

Loads dataset topology (nodes.parquet `id`, edges.parquet `src`/`dst`) into an in-memory directed
`nx.DiGraph` (for PageRank and directed BFS) and simple undirected `nx.Graph` (for weakly connected
components, Louvain modularity communities, triangle count, and clustering coefficient).
"""
from __future__ import annotations

import time
from collections import Counter
from dataclasses import dataclass, field

from .. import compute, datasets
from ..adapters.base import Adapter
from . import spec as analysis_spec


@dataclass
class AnalysisRunResult:
    summary: dict
    e2e_ms: float
    engine_ms: float
    rows: int
    extra: dict = field(default_factory=dict)


def _pagerank_no_scipy(G_di, alpha: float, max_iter: int, tol: float) -> dict[str, float]:
    """Exact NumPy equivalent of networkx._pagerank_scipy when scipy is absent from the container."""
    import networkx as nx
    import numpy as np

    nodelist = list(G_di)
    n = len(nodelist)
    if n == 0:
        return {}
    idx = {u: i for i, u in enumerate(nodelist)}
    m = G_di.number_of_edges()
    src_i = np.empty(m, dtype=np.int32)
    dst_i = np.empty(m, dtype=np.int32)
    wts = np.empty(m, dtype=np.float64)
    for k, (u, v, d) in enumerate(G_di.edges(data=True)):
        src_i[k] = idx[u]
        dst_i[k] = idx[v]
        wts[k] = float(d.get("weight", 1.0))

    out_w = np.bincount(src_i, weights=wts, minlength=n).astype(np.float64)
    is_dangling = np.where(out_w == 0.0)[0]
    safe_out = np.where(out_w > 0.0, out_w, 1.0)
    edge_prob = wts / safe_out[src_i]

    x = np.full(n, 1.0 / n, dtype=np.float64)
    base = (1.0 - alpha) / n
    for _ in range(max_iter):
        xlast = x
        dang_mass = float(x[is_dangling].sum()) if len(is_dangling) else 0.0
        incoming = np.bincount(dst_i, weights=x[src_i] * edge_prob, minlength=n)
        x = alpha * (incoming + dang_mass / n) + base
        if float(np.abs(x - xlast).sum()) < n * tol:
            return dict(zip(nodelist, map(float, x)))
    raise nx.PowerIterationFailedConvergence(max_iter)


def run_pagerank(G_di, G_un, params: dict) -> tuple[dict, float, dict]:
    import networkx as nx

    alpha = float(params.get("damping", 0.85))
    max_iter = int(params.get("nx_max_iter", 100))
    tol = float(params.get("nx_tol", 1e-8))
    top_k = int(params.get("top_k", 20))

    t0 = time.perf_counter()
    backend = "networkx_scipy"
    try:
        scores = nx.pagerank(G_di, alpha=alpha, max_iter=max_iter, tol=tol, weight="weight")
    except ModuleNotFoundError as e:
        if "scipy" not in str(e):
            raise
        backend = "numpy_power_iter_no_scipy"
        scores = _pagerank_no_scipy(G_di, alpha=alpha, max_iter=max_iter, tol=tol)
    engine_ms = round((time.perf_counter() - t0) * 1000, 3)

    raw_sum = float(sum(scores.values()))
    norm = {nid: (val / raw_sum if raw_sum > 0 else 0.0) for nid, val in scores.items()}
    ranked = sorted(norm.items(), key=lambda kv: (-kv[1], kv[0]))
    vals = list(norm.values())
    summary = {
        "raw_rank_sum": round(raw_sum, 9),
        "normalized_rank_sum": round(float(sum(vals)), 9),
        "max_rank": round(float(max(vals)) if vals else 0.0, 10),
        "min_rank": round(float(min(vals)) if vals else 0.0, 10),
        "top_k": [{"id": nid, "score": round(float(sc), 10)} for nid, sc in ranked[:top_k]],
    }
    return summary, engine_ms, {"pagerank_backend": backend, "nodes_scored": len(scores)}


def run_wcc(G_di, G_un, params: dict) -> tuple[dict, float, dict]:
    import networkx as nx

    top_k = int(params.get("top_k_sizes", 10))
    t0 = time.perf_counter()
    sizes = [len(c) for c in nx.connected_components(G_un)]
    engine_ms = round((time.perf_counter() - t0) * 1000, 3)

    sizes.sort(reverse=True)
    n = G_un.number_of_nodes()
    hist = Counter(sizes)
    summary = {
        "component_count": len(sizes),
        "largest_component_size": sizes[0] if sizes else 0,
        "smallest_component_size": sizes[-1] if sizes else 0,
        "largest_component_fraction": round((sizes[0] / n) if (sizes and n) else 0.0, 6),
        "isolated_vertices": int(hist.get(1, 0)),
        "top_component_sizes": sizes[:top_k],
        "size_histogram": {str(k): int(v) for k, v in sorted(hist.items())},
    }
    return summary, engine_ms, {"components": len(sizes)}


def run_louvain(G_di, G_un, params: dict) -> tuple[dict, float, dict]:
    import networkx as nx

    resolution = float(params.get("resolution", 1.0))
    seed = int(params.get("seed", 42))
    top_k = int(params.get("top_k_sizes", 10))

    t0 = time.perf_counter()
    comms = nx.community.louvain_communities(G_un, weight=None, resolution=resolution, seed=seed)
    engine_ms = round((time.perf_counter() - t0) * 1000, 3)

    t_mod = time.perf_counter()
    mod = float(nx.community.modularity(G_un, comms, weight=None, resolution=resolution))
    mod_ms = round((time.perf_counter() - t_mod) * 1000, 3)
    sizes = sorted((len(c) for c in comms), reverse=True)
    summary = {
        "community_count": len(sizes),
        "modularity": round(mod, 6),
        "largest_community_size": sizes[0] if sizes else 0,
        "smallest_community_size": sizes[-1] if sizes else 0,
        "top_community_sizes": sizes[:top_k],
    }
    return summary, engine_ms, {"modularity_eval_ms": mod_ms}


def run_bfs_shortest_paths(G_di, G_un, params: dict) -> tuple[dict, float, dict]:
    import networkx as nx

    sources = list(params.get("sources") or ["PLT-01", "PRD-001", "SUP-001", "DC-01", "CUS-0001"])
    directed = bool(params.get("directed", True))
    G = G_di if directed else G_un

    t0 = time.perf_counter()
    raw = {src: (nx.single_source_shortest_path_length(G, src) if src in G else {}) for src in sources}
    engine_ms = round((time.perf_counter() - t0) * 1000, 3)

    per_source = {}
    total_pairs = 0
    for src in sources:
        dmap = raw[src]
        hist = Counter(dmap.values())
        cnt = len(dmap)
        total_pairs += cnt
        max_d = max(dmap.values()) if dmap else -1
        mean_d = (sum(dmap.values()) / cnt) if cnt else 0.0
        per_source[src] = {
            "reachable_nodes": cnt,
            "max_distance": int(max_d),
            "mean_distance": round(float(mean_d), 6),
            "distance_histogram": {str(d): int(c) for d, c in sorted(hist.items())},
        }
    summary = {
        "total_reachable_pairs": total_pairs,
        "per_source": per_source,
    }
    return summary, engine_ms, {"sources_count": len(sources)}


def run_triangle_count(G_di, G_un, params: dict) -> tuple[dict, float, dict]:
    import networkx as nx

    t0 = time.perf_counter()
    tri = nx.triangles(G_un)
    engine_ms = round((time.perf_counter() - t0) * 1000, 3)

    vals = list(tri.values())
    summary = {
        "total_triangles": int(sum(vals) // 3),
        "max_vertex_triangles": int(max(vals)) if vals else 0,
        "vertices_with_triangles": int(sum(1 for v in vals if v > 0)),
    }
    return summary, engine_ms, {}


def run_clustering_coefficient(G_di, G_un, params: dict) -> tuple[dict, float, dict]:
    import networkx as nx

    t0 = time.perf_counter()
    cc = nx.clustering(G_un)
    engine_ms = round((time.perf_counter() - t0) * 1000, 3)

    vals = list(cc.values())
    n = len(vals)
    summary = {
        "average_clustering": round(float(sum(vals) / n) if n else 0.0, 9),
        "max_clustering": round(float(max(vals)) if vals else 0.0, 9),
        "nonzero_vertices": int(sum(1 for v in vals if v > 0.0)),
    }
    return summary, engine_ms, {}


ALGORITHMS = {
    "pagerank": run_pagerank,
    "wcc": run_wcc,
    "louvain": run_louvain,
    "bfs_shortest_paths": run_bfs_shortest_paths,
    "triangle_count": run_triangle_count,
    "clustering_coefficient": run_clustering_coefficient,
}


class NetworkXAnalysisLocal(Adapter):
    name = "networkx_analysis_local"
    product = "NetworkX"
    license = "BSD-3-Clause"
    supported_queries = set(ALGORITHMS)
    in_process = True
    supports_reload = True

    def __init__(self):
        self.G_di = None
        self.G_un = None
        self.dataset = None

    def version(self) -> str:
        import networkx

        return networkx.__version__

    def compute(self) -> dict:
        return compute.local_descriptor()

    def setup(self, dataset: str) -> dict:
        dl = datasets.ensure_local(dataset, ("nodes.parquet", "edges.parquet"))
        self.dataset = dataset
        return {"download_ms": round(sum(dl.values()), 1), **self._load()}

    def reload(self) -> dict:
        old_di, old_un = self.G_di, self.G_un
        m = self._load()
        del old_di, old_un
        return {**m, "mode": "swap"}

    def _load(self) -> dict:
        import networkx as nx
        import pyarrow.parquet as pq

        t0 = time.perf_counter()
        ds_dir = datasets.dataset_dir(self.dataset)
        node_ids = pq.read_table(ds_dir / "nodes.parquet", columns=["id"]).column("id").to_pylist()
        et = pq.read_table(ds_dir / "edges.parquet", columns=["src", "dst"])
        srcs = et.column("src").to_pylist()
        dsts = et.column("dst").to_pylist()
        del et
        read_ms = self.now_ms(t0)

        G_di = nx.DiGraph()
        G_di.add_nodes_from(node_ids)
        for u, v in zip(srcs, dsts):
            if G_di.has_edge(u, v):
                G_di[u][v]["weight"] += 1.0
            else:
                G_di.add_edge(u, v, weight=1.0)

        G_un = nx.Graph()
        G_un.add_nodes_from(node_ids)
        G_un.add_edges_from((u, v) for u, v in zip(srcs, dsts) if u != v)

        raw_edges = len(srcs)
        del node_ids, srcs, dsts
        self.G_di, self.G_un = G_di, G_un
        return {
            "read_ms": read_ms,
            "load_ms": self.now_ms(t0),
            "nodes": G_di.number_of_nodes(),
            "edges": raw_edges,
            "directed_unique_edges": G_di.number_of_edges(),
            "undirected_simple_edges": G_un.number_of_edges(),
        }

    def run_analysis(self, algo: dict) -> AnalysisRunResult:
        aid = algo["id"]
        fn = ALGORITHMS[aid]
        params = algo.get("parameters") or {}
        t0 = time.perf_counter()
        summary, engine_ms, extra = fn(self.G_di, self.G_un, params)
        e2e_ms = self.now_ms(t0)
        return AnalysisRunResult(
            summary=summary,
            e2e_ms=e2e_ms,
            engine_ms=engine_ms,
            rows=self.G_di.number_of_nodes(),
            extra={"summary": summary, **extra},
        )

    def teardown(self) -> None:
        self.G_di = None
        self.G_un = None


class NetworkXAnalysisDatabricksApp(NetworkXAnalysisLocal):
    name = "networkx_analysis_databricks_app"
