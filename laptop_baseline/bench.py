"""Benchmark Relate vs NetworkX on the same random multi-digraph.

Usage:
  python bench.py --backend relate   --n 10000 --m 40000
  python bench.py --backend networkx --n 10000 --m 40000

Each run prints one JSON line with timings (seconds) and peak RSS (MB).
Each backend runs in its own process so peak memory is not shared.
"""
import argparse
import json
import os
import pickle
import resource
import shutil
import sys
import time

import numpy as np

KINDS = ["KNOWS", "LIKES", "WORKS_WITH"]
N_QUERY_NODES = 200  # sample size for the 2-hop neighbourhood benchmark
BATCH = 5000
BASE = "/tmp/relate_bench"


def gen_edges(n, m, seed=0):
    rng = np.random.default_rng(seed)
    src = rng.integers(0, n, m)
    dst = rng.integers(0, n, m)
    kind = rng.integers(0, len(KINDS), m)
    query_nodes = rng.integers(0, n, N_QUERY_NODES)
    return src, dst, kind, query_nodes


def peak_rss_mb():
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # macOS reports bytes, Linux reports kilobytes
    return rss / (1024 * 1024) if sys.platform == "darwin" else rss / 1024


def timed(fn):
    t = time.perf_counter()
    out = fn()
    return time.perf_counter() - t, out


def bench_relate(n, m):
    import relate

    src, dst, kind, query_nodes = gen_edges(n, m)
    path = os.path.join(BASE, f"store_{n}_{m}")
    if os.path.exists(path):
        shutil.rmtree(path)
    res = {}

    db = relate.connect(path)
    db.execute("CREATE INDEX n_id IF NOT EXISTS FOR (n:N) ON (n.id)")

    def load_nodes():
        for start in range(0, n, BATCH):
            rows = [{"id": i} for i in range(start, min(n, start + BATCH))]
            db.execute("UNWIND $rows AS row CREATE (:N {id: row.id})", {"rows": rows})

    def load_edges():
        for start in range(0, m, BATCH):
            end = min(m, start + BATCH)
            rows = [
                {"s": int(src[i]), "d": int(dst[i]), "k": KINDS[kind[i]]}
                for i in range(start, end)
            ]
            db.execute(
                "UNWIND $rows AS row "
                "MATCH (a:N {id: row.s}), (b:N {id: row.d}) "
                "CREATE (a)-[:R {kind: row.k}]->(b)",
                {"rows": rows},
            )

    res["load_nodes_s"], _ = timed(load_nodes)
    res["load_edges_s"], _ = timed(load_edges)
    res["build_total_s"] = res["load_nodes_s"] + res["load_edges_s"]

    # Full edge scan, same shape as the user's query
    q_scan = "MATCH (a)-[r]->(b) RETURN id(a) AS src, id(b) AS dst, r.kind AS rel"
    res["full_scan_s"], rows = timed(lambda: list(db.execute(q_scan)))
    res["full_scan_rows"] = len(rows)

    # 2-hop distinct neighbour count, averaged over sampled start nodes
    q_hop = "MATCH (a:N {id: $id})-->()-->(c) RETURN count(DISTINCT c) AS c"

    def two_hop():
        return [list(db.execute(q_hop, {"id": int(x)}))[0]["c"] for x in query_nodes]

    res["two_hop_total_s"], _ = timed(two_hop)
    res["two_hop_per_query_ms"] = res["two_hop_total_s"] / N_QUERY_NODES * 1000

    # Persistence: close, then reopen from disk (the "reload" cost)
    db.close()
    del db

    def reopen():
        d = relate.connect(path)
        # force a read so any lazy load is counted
        list(d.execute("MATCH (n:N) RETURN count(n) AS c"))
        return d

    res["reopen_s"], db2 = timed(reopen)
    db2.close()

    res["store_size_mb"] = sum(
        os.path.getsize(os.path.join(dp, f))
        for dp, _, fs in os.walk(path) for f in fs
    ) / (1024 * 1024)
    res["peak_rss_mb"] = peak_rss_mb()
    return res


def bench_networkx(n, m):
    import networkx as nx
    import pandas as pd

    src, dst, kind, query_nodes = gen_edges(n, m)
    # Data already in memory as a DataFrame (e.g. loaded from Delta); not timed
    df = pd.DataFrame({
        "src": src,
        "dst": dst,
        "rel": [KINDS[k] for k in kind],
    })
    res = {}

    def build():
        G = nx.from_pandas_edgelist(
            df, source="src", target="dst", edge_attr="rel",
            create_using=nx.MultiDiGraph,
        )
        G.add_nodes_from(range(n))  # include isolated nodes, like the Relate store
        return G

    res["build_total_s"], G = timed(build)
    res["load_nodes_s"] = None
    res["load_edges_s"] = None

    q_scan = None
    res["full_scan_s"], rows = timed(
        lambda: [(u, v, d["rel"]) for u, v, d in G.edges(data=True)]
    )
    res["full_scan_rows"] = len(rows)

    def two_hop():
        out = []
        for x in query_nodes:
            s = set()
            for y in G.successors(int(x)):
                s.update(G.successors(y))
            out.append(len(s))
        return out

    res["two_hop_total_s"], _ = timed(two_hop)
    res["two_hop_per_query_ms"] = res["two_hop_total_s"] / N_QUERY_NODES * 1000

    # Persistence: pickle to disk, then reload (the closest NetworkX analogue)
    path = os.path.join(BASE, f"nx_{n}_{m}.pkl")
    res["save_s"], _ = timed(lambda: pickle.dump(G, open(path, "wb")))

    def reload():
        with open(path, "rb") as f:
            return pickle.load(f)

    res["reopen_s"], _ = timed(reload)
    res["store_size_mb"] = os.path.getsize(path) / (1024 * 1024)
    res["peak_rss_mb"] = peak_rss_mb()
    return res


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--backend", choices=["relate", "networkx"], required=True)
    ap.add_argument("--n", type=int, required=True)
    ap.add_argument("--m", type=int, required=True)
    a = ap.parse_args()
    os.makedirs(BASE, exist_ok=True)
    fn = bench_relate if a.backend == "relate" else bench_networkx
    out = {"backend": a.backend, "n": a.n, "m": a.m, **fn(a.n, a.m)}
    print("RESULT " + json.dumps(out))
