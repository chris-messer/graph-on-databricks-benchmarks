"""Build a single-file Relate store (.rl) from generator-shaped node/edge rows (from the POC builder)."""
from __future__ import annotations

import os
import re
import time
from collections import defaultdict

os.environ.setdefault("RELATE_TELEMETRY", "off")

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
BATCH = 5000


def _ident(name: str) -> str:
    if not _IDENT.match(name):
        raise ValueError(f"unsafe label/type name: {name!r}")
    return name


def build_rl(nodes: list[dict], edges: list[dict], out_path: str) -> dict:
    import relate

    if os.path.exists(out_path):
        os.remove(out_path)
    t0 = time.time()
    conn = relate.connect(out_path)
    try:
        by_label: dict[str, list[dict]] = defaultdict(list)
        for n in nodes:
            by_label[_ident(n["label"])].append(n["props"])
        label_of = {n["id"]: n["label"] for n in nodes}

        for label in by_label:
            conn.execute(f"CREATE CONSTRAINT {label.lower()}_id IF NOT EXISTS FOR (n:{label}) REQUIRE n.id IS UNIQUE")
        for label, rows in by_label.items():
            for i in range(0, len(rows), BATCH):
                conn.execute(f"UNWIND $rows AS r CREATE (n:{label}) SET n = r", {"rows": rows[i:i + BATCH]})

        grouped: dict[tuple[str, str, str], list[dict]] = defaultdict(list)
        dangling = 0
        for e in edges:
            if e["src"] not in label_of or e["dst"] not in label_of:
                dangling += 1
                continue
            key = (label_of[e["src"]], _ident(e["type"]), label_of[e["dst"]])
            grouped[key].append({"s": e["src"], "d": e["dst"], "p": e["props"] or {}})
        for (sl, et, dl), rows in grouped.items():
            q = (f"UNWIND $rows AS r MATCH (a:{sl} {{id: r.s}}), (b:{dl} {{id: r.d}}) "
                 f"CREATE (a)-[x:{et}]->(b) SET x = r.p")
            for i in range(0, len(rows), BATCH):
                conn.execute(q, {"rows": rows[i:i + BATCH]})

        n_count = conn.execute("MATCH (n) RETURN count(n) AS c").fetchone()["c"]
        e_count = conn.execute("MATCH ()-[r]->() RETURN count(r) AS c").fetchone()["c"]
        if hasattr(conn, "flush"):
            conn.flush()
    finally:
        conn.close()
    return {"nodes": n_count, "relationships": e_count, "skipped_dangling_edges": dangling,
            "seconds": round(time.time() - t0, 3), "bytes": os.path.getsize(out_path),
            "relate_version": getattr(relate, "__version__", "?")}


def build_rl_streaming(ds_dir, out_path: str, batch_rows: int = 200_000) -> dict:
    """Same graph as build_rl, read from the dataset's Parquet files in batches so that only one batch of
    rows (plus an id -> label map) is held in Python memory. Used for the largest ceiling-probe datasets."""
    import pyarrow.parquet as pq
    import relate

    if os.path.exists(out_path):
        os.remove(out_path)
    t0 = time.time()
    nf, ef = pq.ParquetFile(f"{ds_dir}/nodes.parquet"), pq.ParquetFile(f"{ds_dir}/edges.parquet")
    ids = nf.read(columns=["id", "label"])
    label_of = dict(zip(ids.column("id").to_pylist(), ids.column("label").to_pylist()))
    del ids
    conn = relate.connect(out_path)
    try:
        for label in sorted(set(label_of.values())):
            _ident(label)
            conn.execute(f"CREATE CONSTRAINT {label.lower()}_id IF NOT EXISTS FOR (n:{label}) REQUIRE n.id IS UNIQUE")
        for b in nf.iter_batches(batch_size=batch_rows):
            by_label: dict[str, list[dict]] = defaultdict(list)
            for r in b.to_pylist():
                label = r.pop("label")
                by_label[_ident(label)].append({k: v for k, v in r.items() if v is not None})
            for label, rows in by_label.items():
                for i in range(0, len(rows), BATCH):
                    conn.execute(f"UNWIND $rows AS r CREATE (n:{label}) SET n = r", {"rows": rows[i:i + BATCH]})
        dangling = 0
        for b in ef.iter_batches(batch_size=batch_rows):
            grouped: dict[tuple[str, str, str], list[dict]] = defaultdict(list)
            for r in b.to_pylist():
                src, dst, typ = r.pop("src"), r.pop("dst"), r.pop("type")
                if src not in label_of or dst not in label_of:
                    dangling += 1
                    continue
                grouped[(label_of[src], _ident(typ), label_of[dst])].append(
                    {"s": src, "d": dst, "p": {k: v for k, v in r.items() if v is not None}})
            for (sl, et, dl), rows in grouped.items():
                q = (f"UNWIND $rows AS r MATCH (a:{sl} {{id: r.s}}), (b:{dl} {{id: r.d}}) "
                     f"CREATE (a)-[x:{et}]->(b) SET x = r.p")
                for i in range(0, len(rows), BATCH):
                    conn.execute(q, {"rows": rows[i:i + BATCH]})
        n_count = conn.execute("MATCH (n) RETURN count(n) AS c").fetchone()["c"]
        e_count = conn.execute("MATCH ()-[r]->() RETURN count(r) AS c").fetchone()["c"]
        if hasattr(conn, "flush"):
            conn.flush()
    finally:
        conn.close()
    return {"nodes": n_count, "relationships": e_count, "skipped_dangling_edges": dangling,
            "seconds": round(time.time() - t0, 3), "bytes": os.path.getsize(out_path),
            "relate_version": getattr(relate, "__version__", "?"), "streaming": True}
