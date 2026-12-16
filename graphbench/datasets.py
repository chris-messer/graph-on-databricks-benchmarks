"""Seeded supply-chain datasets at several scales, written as typed Parquet (then Delta and .rl).

A dataset of scale K is K copies ("clusters") of the POC generator, each with its own seed and an
ID suffix, plus a small share of cross-cluster edges so the graph is one connected network rather
than K islands. Cluster 0 keeps the POC IDs and seed, so it is exactly the POC graph.

Per-node degrees therefore match the POC at every scale. MADE_AT edges never cross clusters: an
unbounded MADE_AT* traversal from a plant stays inside its cluster (385 paths from PLT-01 at every
scale), which keeps the unbounded-path query finite and comparable across scales.
"""
from __future__ import annotations

import json
import os
import random
import time
from datetime import date, timedelta
from pathlib import Path

from . import supply_chain
from .graph_schema import EDGE_COLUMNS, NODE_COLUMNS

REPO_ROOT = Path(__file__).resolve().parent.parent
CROSS_SEED_SALT = 7_919


def data_dir() -> Path:
    return Path(os.environ.get("GRAPHBENCH_DATA_DIR", REPO_ROOT / "data"))


def dataset_dir(dataset: str) -> Path:
    return data_dir() / dataset


def volume_root() -> str | None:
    return os.environ.get("GRAPHBENCH_VOLUME")


def volume_dataset_dir(dataset: str) -> str:
    """Folder of one dataset's files in the volume. GRAPHBENCH_DATASET_ROOT picks the build method's folder:
    "datasets" (the earlier laptop-built files) or "datasets_spark" (built by the Databricks jobs in jobs/)."""
    return f"{volume_root()}/{os.environ.get('GRAPHBENCH_DATASET_ROOT', 'datasets')}/{dataset}"


FILES = ("nodes.parquet", "edges.parquet", "graph.rl", "expected.json", "manifest.json")


# ---------------------------------------------------------------- generation
def _suffix(c: int) -> str:
    return "" if c == 0 else f".k{c:04d}"


def generate(clusters: int, seed: int) -> tuple[list[dict], list[dict]]:
    nodes: list[dict] = []
    edges: list[dict] = []
    by_cluster: list[dict[str, list[str]]] = []
    for c in range(clusters):
        n_c, e_c = supply_chain.generate(seed + c)
        sfx = _suffix(c)
        ids: dict[str, list[str]] = {}
        for n in n_c:
            nid = n["id"] + sfx
            props = dict(n["props"], id=nid)
            nodes.append({"id": nid, "label": n["label"], "props": props})
            key = n["label"]
            if key == "Supplier" and props.get("tier") == 1:
                ids.setdefault("Tier1", []).append(nid)
            ids.setdefault(key, []).append(nid)
        for e in e_c:
            edges.append({"src": e["src"] + sfx, "dst": e["dst"] + sfx, "type": e["type"], "props": e["props"]})
        by_cluster.append(ids)

    if clusters > 1:
        rnd = random.Random(seed * CROSS_SEED_SALT)
        start = date(2026, 1, 1)

        def other(c: int) -> dict[str, list[str]]:
            o = rnd.randrange(clusters - 1)
            return by_cluster[o + 1 if o >= c else o]

        for c, ids in enumerate(by_cluster):
            for cid in ids["Customer"]:
                if rnd.random() < 0.2:
                    edges.append({"src": cid, "dst": rnd.choice(other(c)["Product"]), "type": "ORDERS",
                                  "props": {"units_ytd": rnd.randint(10, 5000), "orders_ytd": rnd.randint(1, 60),
                                            "last_order_date": str(start + timedelta(days=rnd.randint(0, 330)))}})
            for pid in ids["Part"]:
                if rnd.random() < 0.1:
                    edges.append({"src": rnd.choice(other(c)["Tier1"]), "dst": pid, "type": "SUPPLIES",
                                  "props": {"unit_price": round(rnd.uniform(0.8, 1.3) * 10, 2),
                                            "lead_time_days": rnd.randint(5, 90), "share_pct": 25.0}})
            for plid in ids["Plant"]:
                edges.append({"src": plid, "dst": rnd.choice(other(c)["DistributionCenter"]), "type": "SHIPS_TO",
                              "props": {"mode": rnd.choice(["truck", "rail", "ocean", "intermodal"]),
                                        "transit_days": rnd.randint(1, 28)}})
    return nodes, edges


# ---------------------------------------------------------------- parquet I/O
def _arrow_type(t: str):
    import pyarrow as pa

    return {"string": pa.string(), "int": pa.int32(), "bigint": pa.int64(), "double": pa.float64(),
            "boolean": pa.bool_()}[t]


def generate_to_parquet(clusters: int, seed: int, out_dir: Path, flush_rows: int = 500_000) -> dict:
    """Same rows, in the same order, as write_parquet(*generate(clusters, seed)), but written in chunks so only
    node ids (not whole rows) stay in memory. Used for the largest ceiling-probe datasets."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    out_dir.mkdir(parents=True, exist_ok=True)
    nschema = pa.schema([(c, _arrow_type(t)) for c, t in NODE_COLUMNS])
    eschema = pa.schema([(c, _arrow_type(t)) for c, t in EDGE_COLUMNS])
    nw = pq.ParquetWriter(out_dir / "nodes.parquet", nschema)
    ew = pq.ParquetWriter(out_dir / "edges.parquet", eschema)
    nbuf: list[dict] = []
    ebuf: list[dict] = []
    counts = {"nodes": 0, "edges": 0, "nodes_by_label": {}, "edges_by_type": {}}

    def flush(force: bool = False):
        if nbuf and (force or len(nbuf) >= flush_rows):
            nw.write_table(pa.table({c: [n["label"] if c == "label" else n["props"].get(c) for n in nbuf]
                                     for c, _ in NODE_COLUMNS}, schema=nschema))
            nbuf.clear()
        if ebuf and (force or len(ebuf) >= flush_rows):
            ew.write_table(pa.table({c: [e[c] if c in ("src", "dst", "type") else e["props"].get(c) for e in ebuf]
                                     for c, _ in EDGE_COLUMNS}, schema=eschema))
            ebuf.clear()

    def add_edge(e: dict):
        ebuf.append(e)
        counts["edges"] += 1
        counts["edges_by_type"][e["type"]] = counts["edges_by_type"].get(e["type"], 0) + 1

    by_cluster: list[dict[str, list[str]]] = []
    for c in range(clusters):
        n_c, e_c = supply_chain.generate(seed + c)
        sfx = _suffix(c)
        ids: dict[str, list[str]] = {}
        for n in n_c:
            nid = n["id"] + sfx
            props = dict(n["props"], id=nid)
            nbuf.append({"id": nid, "label": n["label"], "props": props})
            counts["nodes"] += 1
            counts["nodes_by_label"][n["label"]] = counts["nodes_by_label"].get(n["label"], 0) + 1
            key = n["label"]
            if key == "Supplier" and props.get("tier") == 1:
                ids.setdefault("Tier1", []).append(nid)
            ids.setdefault(key, []).append(nid)
        for e in e_c:
            add_edge({"src": e["src"] + sfx, "dst": e["dst"] + sfx, "type": e["type"], "props": e["props"]})
        by_cluster.append({k: v for k, v in ids.items() if k in ("Customer", "Product", "Tier1", "Part", "Plant",
                                                                  "DistributionCenter")})
        flush()

    if clusters > 1:
        rnd = random.Random(seed * CROSS_SEED_SALT)
        start = date(2026, 1, 1)

        def other(c: int) -> dict[str, list[str]]:
            o = rnd.randrange(clusters - 1)
            return by_cluster[o + 1 if o >= c else o]

        for c, ids in enumerate(by_cluster):
            for cid in ids["Customer"]:
                if rnd.random() < 0.2:
                    add_edge({"src": cid, "dst": rnd.choice(other(c)["Product"]), "type": "ORDERS",
                              "props": {"units_ytd": rnd.randint(10, 5000), "orders_ytd": rnd.randint(1, 60),
                                        "last_order_date": str(start + timedelta(days=rnd.randint(0, 330)))}})
            for pid in ids["Part"]:
                if rnd.random() < 0.1:
                    add_edge({"src": rnd.choice(other(c)["Tier1"]), "dst": pid, "type": "SUPPLIES",
                              "props": {"unit_price": round(rnd.uniform(0.8, 1.3) * 10, 2),
                                        "lead_time_days": rnd.randint(5, 90), "share_pct": 25.0}})
            for plid in ids["Plant"]:
                add_edge({"src": plid, "dst": rnd.choice(other(c)["DistributionCenter"]), "type": "SHIPS_TO",
                          "props": {"mode": rnd.choice(["truck", "rail", "ocean", "intermodal"]),
                                    "transit_days": rnd.randint(1, 28)}})
            flush()
    flush(force=True)
    nw.close()
    ew.close()
    return counts


def write_parquet(nodes: list[dict], edges: list[dict], out_dir: Path) -> dict:
    import pyarrow as pa
    import pyarrow.parquet as pq

    out_dir.mkdir(parents=True, exist_ok=True)
    ncols = {c: [] for c, _ in NODE_COLUMNS}
    for n in nodes:
        p = n["props"]
        for c, _ in NODE_COLUMNS:
            ncols[c].append(n["label"] if c == "label" else p.get(c))
    ecols = {c: [] for c, _ in EDGE_COLUMNS}
    for e in edges:
        p = e["props"]
        for c, _ in EDGE_COLUMNS:
            ecols[c].append(e[c] if c in ("src", "dst", "type") else p.get(c))
    nschema = pa.schema([(c, _arrow_type(t)) for c, t in NODE_COLUMNS])
    eschema = pa.schema([(c, _arrow_type(t)) for c, t in EDGE_COLUMNS])
    pq.write_table(pa.table(ncols, schema=nschema), out_dir / "nodes.parquet")
    pq.write_table(pa.table(ecols, schema=eschema), out_dir / "edges.parquet")
    return {"nodes": len(nodes), "edges": len(edges)}


def read_rows(ds_dir: Path) -> tuple[list[dict], list[dict]]:
    """Read the Parquet files back into generator-shaped rows (NULL properties dropped)."""
    import pyarrow.parquet as pq

    nodes = []
    for r in pq.read_table(ds_dir / "nodes.parquet").to_pylist():
        label = r.pop("label")
        nodes.append({"id": r["id"], "label": label, "props": {k: v for k, v in r.items() if v is not None}})
    edges = []
    for r in pq.read_table(ds_dir / "edges.parquet").to_pylist():
        src, dst, typ = r.pop("src"), r.pop("dst"), r.pop("type")
        edges.append({"src": src, "dst": dst, "type": typ, "props": {k: v for k, v in r.items() if v is not None}})
    return nodes, edges


def read_manifest(ds_dir: Path) -> dict:
    try:
        return json.loads((ds_dir / "manifest.json").read_text())
    except (OSError, ValueError):
        return {}


# ---------------------------------------------------------------- volume sync (Files API)
def download_from_volume(dataset: str, files: tuple[str, ...], client=None) -> dict:
    """Copy dataset files from the UC volume to local disk. Returns per-file download ms."""
    import shutil

    root = volume_root()
    if not root:
        raise RuntimeError("GRAPHBENCH_VOLUME is not set; cannot download dataset files")
    if client is None:
        from .warehouse import workspace_client

        client = workspace_client()
    out = dataset_dir(dataset)
    out.mkdir(parents=True, exist_ok=True)
    timings = {}
    for name in files:
        local = out / name
        if local.exists():
            timings[name] = 0.0
            continue
        t0 = time.perf_counter()
        resp = client.files.download(f"{volume_dataset_dir(dataset)}/{name}")
        with open(str(local) + ".part", "wb") as f:
            shutil.copyfileobj(resp.contents, f, length=1 << 20)
        os.replace(str(local) + ".part", local)
        timings[name] = round((time.perf_counter() - t0) * 1000, 1)
    return timings


def ensure_local(dataset: str, files: tuple[str, ...]) -> dict:
    """Make sure the dataset files exist locally, downloading from the volume if needed."""
    missing = tuple(f for f in files if not (dataset_dir(dataset) / f).exists())
    if not missing:
        return {f: 0.0 for f in files}
    if not volume_root():
        raise FileNotFoundError(
            f"dataset {dataset!r} is missing {missing} under {dataset_dir(dataset)}; "
            "run scripts/generate_datasets.py first")
    return download_from_volume(dataset, missing)
