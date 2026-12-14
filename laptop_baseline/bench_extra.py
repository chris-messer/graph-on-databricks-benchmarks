"""Extra benchmarks for Relate 1.5.0 vs NetworkX.

Items:
  prep    write the same source edges/nodes as Parquet (Delta-like) and CSV
  reload  reopen Relate store vs rebuild NetworkX graph from Parquet, fresh process each run
  build   build from the same Parquet source: Relate via UNWIND batches, Relate via LOAD CSV, NetworkX
  incr    add 1k / 10k / 100k edges to an existing store; NetworkX add + pickle re-save; single-edge write latency
  agent   per-call cost of a point query: CLI, fresh Python process, warm in-process

Run with:  python bench_extra.py --item reload
"""
import argparse
import json
import os
import pickle
import shutil
import statistics
import subprocess
import sys
import time

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

import bench  # gen_edges, KINDS, BASE

BASE = bench.BASE
SRC = os.path.join(BASE, "src")
CLI = os.environ.get("RELATE_CLI", "/tmp/relate_bench/dl/relate-darwin-arm64")
OUT = os.path.join(BASE, "results_extra_v150.jsonl")
BATCH = 5000
PY = sys.executable
# Telemetry is on by default in the CLI; turn it off for benchmark subprocesses only.
CHILD_ENV = {**os.environ, "RELATE_TELEMETRY": "off"}


def paths(n, m):
    t = f"{n}_{m}"
    return {
        "edges_pq": os.path.join(SRC, f"edges_{t}.parquet"),
        "nodes_pq": os.path.join(SRC, f"nodes_{t}.parquet"),
        "edges_csv": os.path.join(SRC, f"edges_{t}.csv"),
        "nodes_csv": os.path.join(SRC, f"nodes_{t}.csv"),
        "relate_store": os.path.join(BASE, f"store_{t}"),
        "nx_pkl": os.path.join(BASE, f"nx_{t}.pkl"),
    }


def record(row):
    with open(OUT, "a") as f:
        f.write(json.dumps(row) + "\n")
    print("ROW " + json.dumps(row), flush=True)


def median(xs):
    return statistics.median(xs)


# ---------- prep ----------

def prep(n, m):
    os.makedirs(SRC, exist_ok=True)
    p = paths(n, m)
    src, dst, kind, _ = bench.gen_edges(n, m)
    edf = pd.DataFrame({
        "s": src.astype("int64"),
        "d": dst.astype("int64"),
        "k": np.array(bench.KINDS)[kind],
    })
    nodedf = pd.DataFrame({"id": np.arange(n, dtype="int64")})
    edf.to_parquet(p["edges_pq"], index=False)
    nodedf.to_parquet(p["nodes_pq"], index=False)
    edf.to_csv(p["edges_csv"], index=False)
    nodedf.to_csv(p["nodes_csv"], index=False)
    record({"item": "prep", "n": n, "m": m,
            "edges_parquet_mb": os.path.getsize(p["edges_pq"]) / 2**20,
            "edges_csv_mb": os.path.getsize(p["edges_csv"]) / 2**20})


# ---------- child processes (fresh interpreter per measurement) ----------

def child(kind, a):
    if kind == "relate_reload":
        t0 = time.perf_counter()
        import relate
        db = relate.connect(a.store)
        nn = list(db.execute("MATCH (n:N) RETURN count(n) AS c"))[0]["c"]
        ne = list(db.execute("MATCH ()-[r]->() RETURN count(r) AS c"))[0]["c"]
        return {"seconds": time.perf_counter() - t0, "nodes": nn, "edges": ne}

    if kind == "nx_rebuild":
        t0 = time.perf_counter()
        import networkx as nx
        df = pd.read_parquet(a.edges_pq)
        G = nx.from_pandas_edgelist(df, source="s", target="d", edge_attr="k",
                                    create_using=nx.MultiDiGraph)
        G.add_nodes_from(range(a.n))
        return {"seconds": time.perf_counter() - t0,
                "nodes": G.number_of_nodes(), "edges": G.number_of_edges()}

    if kind == "relate_unwind_build":
        import relate
        if os.path.exists(a.store):
            shutil.rmtree(a.store)
        t0 = time.perf_counter()
        table = pq.read_table(a.edges_pq).to_pylist()
        db = relate.connect(a.store)
        db.execute("CREATE INDEX n_id IF NOT EXISTS FOR (n:N) ON (n.id)")
        for start in range(0, a.n, BATCH):
            rows = [{"id": i} for i in range(start, min(a.n, start + BATCH))]
            db.execute("UNWIND $rows AS row CREATE (:N {id: row.id})", {"rows": rows})
        for start in range(0, len(table), BATCH):
            rows = [{"s": r["s"], "d": r["d"], "k": r["k"]}
                    for r in table[start:start + BATCH]]
            db.execute(
                "UNWIND $rows AS row "
                "MATCH (a:N {id: row.s}), (b:N {id: row.d}) "
                "CREATE (a)-[:R {kind: row.k}]->(b)",
                {"rows": rows},
            )
        db.close()
        return {"seconds": time.perf_counter() - t0}

    raise SystemExit(f"unknown child {kind}")


def run_child(kind, a, store=None):
    cmd = [PY, os.path.abspath(__file__), "--child", kind,
           "--n", str(a.n), "--m", str(a.m),
           "--edges-pq", paths(a.n, a.m)["edges_pq"],
           "--store", store or paths(a.n, a.m)["relate_store"]]
    r = subprocess.run(cmd, capture_output=True, text=True, env=CHILD_ENV)
    if r.returncode != 0:
        raise RuntimeError(f"child {kind} failed:\n{r.stderr[-2000:]}")
    line = [l for l in r.stdout.splitlines() if l.startswith("CHILD ")][-1]
    return json.loads(line[len("CHILD "):])


# ---------- item: reload ----------

def item_reload(a):
    for n, m in [(100000, 400000), (1000000, 4000000)]:
        a.n, a.m = n, m
        rel, nxr = [], []
        for _ in range(3):
            rel.append(run_child("relate_reload", a)["seconds"])
            nxr.append(run_child("nx_rebuild", a)["seconds"])
        record({"item": "1_reload", "n": n, "m": m,
                "relate_reopen_median_s": median(rel), "relate_reopen_runs_s": rel,
                "nx_rebuild_from_parquet_median_s": median(nxr), "nx_rebuild_runs_s": nxr})


# ---------- item: build from same source ----------

def cli(store, query, load_dir, env=CHILD_ENV):
    cmd = [CLI, "--load-csv-dir", load_dir, "-d", store, "--json", query]
    r = subprocess.run(cmd, capture_output=True, text=True, env=env)
    if r.returncode != 0:
        raise RuntimeError(f"CLI failed: {r.stderr[-1000:] or r.stdout[-1000:]}")
    return r


CSV_CHUNK_ROWS = 300000  # keeps each file well under LOAD CSV's ~8 MiB local cap


def csv_chunks(csv_path, rows_per_chunk=CSV_CHUNK_ROWS):
    """Split a CSV (with header) into header-carrying chunks; cached on disk."""
    stem = os.path.splitext(csv_path)[0]
    chunk_dir = stem + "_chunks"
    if os.path.isdir(chunk_dir) and os.listdir(chunk_dir):
        return sorted(os.path.join(chunk_dir, f) for f in os.listdir(chunk_dir))
    os.makedirs(chunk_dir)
    out = []
    with open(csv_path) as f:
        header = f.readline()
        i, buf = 0, []
        for line in f:
            buf.append(line)
            if len(buf) == rows_per_chunk:
                path = os.path.join(chunk_dir, f"part_{i:04d}.csv")
                with open(path, "w") as g:
                    g.write(header + "".join(buf))
                out.append(path)
                i, buf = i + 1, []
        if buf:
            path = os.path.join(chunk_dir, f"part_{i:04d}.csv")
            with open(path, "w") as g:
                g.write(header + "".join(buf))
            out.append(path)
    return out


def relate_csv_build(a):
    p = paths(a.n, a.m)
    store = os.path.join(BASE, f"store_csv_{a.n}_{a.m}")
    if os.path.exists(store):
        shutil.rmtree(store)
    # chunk files are prepared before timing starts (same source data)
    node_parts = csv_chunks(p["nodes_csv"])
    edge_parts = csv_chunks(p["edges_csv"])
    t0 = time.perf_counter()
    cli(store, "CREATE INDEX n_id IF NOT EXISTS FOR (n:N) ON (n.id)", SRC)
    for part in node_parts:
        cli(store,
            f"LOAD CSV WITH HEADERS FROM 'file://{part}' AS row "
            "CREATE (:N {id: toInteger(row.id)})", SRC)
    for part in edge_parts:
        cli(store,
            f"LOAD CSV WITH HEADERS FROM 'file://{part}' AS row "
            "MATCH (a:N {id: toInteger(row.s)}), (b:N {id: toInteger(row.d)}) "
            "CREATE (a)-[:R {kind: row.k}]->(b)", SRC)
    return {"seconds": time.perf_counter() - t0,
            "node_chunks": len(node_parts), "edge_chunks": len(edge_parts)}


def item_build(a):
    for n, m in [(100000, 400000), (1000000, 4000000)]:
        a.n, a.m = n, m
        runs = 3 if n == 100000 else 1
        uw, csvb, nxb = [], [], []
        for _ in range(runs):
            uw.append(run_child("relate_unwind_build", a,
                                store=os.path.join(BASE, f"store_unwind_{n}_{m}"))["seconds"])
            csvb.append(relate_csv_build(a)["seconds"])
            nxb.append(run_child("nx_rebuild", a)["seconds"])
        record({"item": "2_build_same_source", "n": n, "m": m, "runs": runs,
                "relate_unwind_median_s": median(uw), "relate_unwind_runs_s": uw,
                "relate_load_csv_median_s": median(csvb), "relate_load_csv_runs_s": csvb,
                "nx_rebuild_from_parquet_median_s": median(nxb), "nx_rebuild_runs_s": nxb})


# ---------- item: incremental writes ----------

def item_incr(a, n=100000, m=400000, trials=3):
    import networkx as nx
    import relate
    p = paths(n, m)
    df = pd.read_parquet(p["edges_pq"])
    for batch in [1000, 10000, 100000]:
        rel_add, nx_add, nx_save = [], [], []
        for trial in range(trials):
            rng = np.random.default_rng(1000 + trial)
            ns = rng.integers(0, n, batch)
            nd = rng.integers(0, n, batch)
            nk = np.array(bench.KINDS)[rng.integers(0, len(bench.KINDS), batch)]

            tmp = os.path.join(BASE, "incr_store")
            if os.path.exists(tmp):
                shutil.rmtree(tmp)
            shutil.copytree(p["relate_store"], tmp)
            db = relate.connect(tmp)
            t0 = time.perf_counter()
            for start in range(0, batch, BATCH):
                end = min(batch, start + BATCH)
                rows = [{"s": int(ns[i]), "d": int(nd[i]), "k": str(nk[i])}
                        for i in range(start, end)]
                db.execute(
                    "UNWIND $rows AS row "
                    "MATCH (a:N {id: row.s}), (b:N {id: row.d}) "
                    "CREATE (a)-[:R {kind: row.k}]->(b)",
                    {"rows": rows},
                )
            rel_add.append(time.perf_counter() - t0)
            db.close()
            shutil.rmtree(tmp)

            G = nx.from_pandas_edgelist(df, source="s", target="d", edge_attr="k",
                                        create_using=nx.MultiDiGraph)
            G.add_nodes_from(range(n))
            t0 = time.perf_counter()
            G.add_edges_from((int(ns[i]), int(nd[i]), {"k": str(nk[i])})
                             for i in range(batch))
            nx_add.append(time.perf_counter() - t0)
            t0 = time.perf_counter()
            with open(p["nx_pkl"] + ".incr", "wb") as f:
                pickle.dump(G, f)
            nx_save.append(time.perf_counter() - t0)
            os.remove(p["nx_pkl"] + ".incr")
        record({"item": "3_incremental_batch", "n": n, "m": m, "batch_edges": batch,
                "trials": trials,
                "relate_add_median_s": median(rel_add), "relate_add_runs_s": rel_add,
                "nx_add_median_s": median(nx_add), "nx_add_runs_s": nx_add,
                "nx_resave_pickle_median_s": median(nx_save), "nx_resave_runs_s": nx_save})

    # single-edge write latency (one autocommit statement per edge)
    ops = 200
    tmp = os.path.join(BASE, "incr_store")
    if os.path.exists(tmp):
        shutil.rmtree(tmp)
    shutil.copytree(p["relate_store"], tmp)
    db = relate.connect(tmp)
    rng = np.random.default_rng(7)
    rel_single = []
    for _ in range(ops):
        s, d = int(rng.integers(0, n)), int(rng.integers(0, n))
        t0 = time.perf_counter()
        db.execute("MATCH (a:N {id: $s}), (b:N {id: $d}) CREATE (a)-[:R {kind: $k}]->(b)",
                   {"s": s, "d": d, "k": "KNOWS"})
        rel_single.append(time.perf_counter() - t0)
    db.close()
    shutil.rmtree(tmp)

    G = nx.from_pandas_edgelist(df, source="s", target="d", edge_attr="k",
                                create_using=nx.MultiDiGraph)
    G.add_nodes_from(range(n))
    nx_add1, nx_save1 = [], []
    for _ in range(ops):
        s, d = int(rng.integers(0, n)), int(rng.integers(0, n))
        t0 = time.perf_counter()
        G.add_edge(s, d, k="KNOWS")
        nx_add1.append(time.perf_counter() - t0)
    for _ in range(10):
        s, d = int(rng.integers(0, n)), int(rng.integers(0, n))
        t0 = time.perf_counter()
        G.add_edge(s, d, k="KNOWS")
        with open(p["nx_pkl"] + ".incr", "wb") as f:
            pickle.dump(G, f)
        nx_save1.append(time.perf_counter() - t0)
    os.remove(p["nx_pkl"] + ".incr")
    record({"item": "3_single_edge_write", "n": n, "m": m, "ops_relate": ops,
            "relate_autocommit_median_ms": median(rel_single) * 1000,
            "relate_autocommit_p95_ms": sorted(rel_single)[int(0.95 * ops)] * 1000,
            "nx_add_edge_only_median_ms": median(nx_add1) * 1000,
            "nx_add_edge_plus_pickle_resave_median_ms": median(nx_save1) * 1000,
            "nx_add_edge_plus_pickle_resave_samples": len(nx_save1)})


# ---------- item: agent per-call overhead ----------

def item_agent(a, n=100000, m=400000, runs=10):
    p = paths(n, m)
    store, pkl = p["relate_store"], p["nx_pkl"]
    q_cli = "MATCH (a:N {id: 12345})-->(b) RETURN count(b) AS c"
    q_py = q_cli

    def wall(cmd, env=CHILD_ENV):
        ts = []
        for _ in range(runs):
            t0 = time.perf_counter()
            subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                           check=True, env=env)
            ts.append(time.perf_counter() - t0)
        return ts

    base = wall([PY, "-c", "pass"])
    cli_t = wall([CLI, "--json", "-d", store, q_cli])
    rel_py = wall([PY, "-c",
                   f"import relate; db=relate.connect({store!r}); "
                   f"list(db.execute({q_py!r}))"])
    nx_py = wall([PY, "-c",
                  f"import pickle; G=pickle.load(open({pkl!r},'rb')); "
                  f"len(list(G.successors(12345)))"])

    # warm, in-process (connection already open)
    import relate
    db = relate.connect(store)
    rng = np.random.default_rng(3)
    ids = rng.integers(0, n, 1000)
    q_param = "MATCH (a:N {id: $id})-->(b) RETURN count(b) AS c"
    list(db.execute(q_param, {"id": 0}))
    t0 = time.perf_counter()
    for i in ids:
        list(db.execute(q_param, {"id": int(i)}))
    rel_warm = (time.perf_counter() - t0) / len(ids) * 1000
    db.close()

    import networkx as nx  # noqa: F401
    with open(pkl, "rb") as f:
        G = pickle.load(f)
    t0 = time.perf_counter()
    for i in ids:
        len(list(G.successors(int(i))))
    nx_warm = (time.perf_counter() - t0) / len(ids) * 1000

    record({"item": "4_agent_per_call", "n": n, "m": m, "runs": runs,
            "python_startup_median_ms": median(base) * 1000,
            "relate_cli_median_ms": median(cli_t) * 1000,
            "relate_python_fresh_process_median_ms": median(rel_py) * 1000,
            "networkx_pickle_fresh_process_median_ms": median(nx_py) * 1000,
            "relate_warm_inprocess_mean_ms": rel_warm,
            "networkx_warm_inprocess_mean_ms": nx_warm,
            "telemetry": "off for benchmark subprocesses (RELATE_TELEMETRY=off)"})


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--item", choices=["prep", "reload", "build", "incr", "agent"])
    ap.add_argument("--child", default=None)
    ap.add_argument("--n", type=int, default=100000)
    ap.add_argument("--m", type=int, default=400000)
    ap.add_argument("--edges-pq", default=None)
    ap.add_argument("--store", default=None)
    a = ap.parse_args()
    if a.child:
        print("CHILD " + json.dumps(child(a.child, a)))
        sys.exit(0)
    os.makedirs(BASE, exist_ok=True)
    if a.item == "prep":
        prep(100000, 400000)
        prep(1000000, 4000000)
    elif a.item == "reload":
        item_reload(a)
    elif a.item == "build":
        item_build(a)
    elif a.item == "incr":
        item_incr(a)
    elif a.item == "agent":
        item_agent(a)
