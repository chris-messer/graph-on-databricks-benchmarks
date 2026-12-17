#!/usr/bin/env python
"""Derive data/<ds>/expected_sparql.json from expected.json (without modifying expected.json) and
verify all spec SPARQL queries against a standalone RDF 1.1 / SPARQL 1.1 reference evaluator.

By default verifies with pyoxigraph (fast W3C SPARQL 1.1 engine covering poc and s100k) and optionally
also checks poc queries with rdflib.

    python scripts/build_sparql_expected.py --datasets poc,s100k --check-rdflib
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from graphbench import datasets, normalize, spec  # noqa: E402

SC_NS = "http://graphbench.databricks.com/supply-chain#"
NODE_BASE = SC_NS + "node/"
EDGE_BASE = SC_NS + "edge/"


def derive_expected_sparql(dataset: str, cypher_expected: dict | None = None) -> dict:
    """Derive SPARQL expected answers from expected.json without altering Cypher expected files."""
    if cypher_expected is None:
        exp_path = datasets.dataset_dir(dataset) / "expected.json"
        cypher_expected = json.loads(exp_path.read_text())
    s = spec.load()
    out = {
        "dataset": dataset,
        "spec_version": s["spec_version"],
        "derived_from": "expected.json",
        "derivation_notes": (
            "q1, q2, q3, q4, q6, q7 match expected.json identically (language_expressibility=exact). "
            "q5_vlp_unbounded is approximate in SPARQL 1.1 (language_expressibility=approximate): "
            "SPARQL property paths have set semantics and expose neither path variables nor length(path), "
            "so its expected answer projects the unique sorted node_id values from Cypher's 385 (node_id, hops) "
            "simple-edge paths (excluding PLT-01, which lies on no simple MADE_AT cycle)."
        ),
        "queries": {},
    }
    for q in s["queries"]:
        qid = q["id"]
        src_entry = cypher_expected["queries"][qid]
        if q.get("language_expressibility") == "approximate":
            sigs_in = src_entry.get("signatures")
            if sigs_in is None:
                raise ValueError(f"{dataset}/{qid}: cannot derive approximate expected answers without signatures")
            unique_nodes = sorted({(row[0],) for row in sigs_in})
            out["queries"][qid] = {
                "engine": f"{src_entry.get('engine')}+sparql_projection",
                "derived_from": f"expected.json#queries.{qid}",
                "derivation": (
                    "Distinct reachable node_id values sorted ascending, projected from Cypher's "
                    f"{src_entry.get('rows')} (node_id, hops) simple-edge paths; drops hops and path multiplicity."
                ),
                "rows": len(unique_nodes),
                "hash": normalize.result_hash(unique_nodes),
                "signatures": [list(t) for t in unique_nodes],
            }
        else:
            out["queries"][qid] = dict(src_entry)
    return out


def verify_pyoxigraph(dataset: str, expected_sparql: dict) -> None:
    import pyarrow.parquet as pq
    import pyoxigraph as ox

    ds_dir = datasets.dataset_dir(dataset)
    t0 = time.perf_counter()
    store = ox.Store()
    rdf_type = ox.NamedNode("http://www.w3.org/1999/02/22-rdf-syntax-ns#type")
    xsd_bool = ox.NamedNode("http://www.w3.org/2001/XMLSchema#boolean")
    xsd_int = ox.NamedNode("http://www.w3.org/2001/XMLSchema#integer")
    xsd_double = ox.NamedNode("http://www.w3.org/2001/XMLSchema#double")
    xsd_str = ox.NamedNode("http://www.w3.org/2001/XMLSchema#string")
    pred_cache: dict[str, ox.NamedNode] = {}

    def pred(name: str) -> ox.NamedNode:
        if name not in pred_cache:
            pred_cache[name] = ox.NamedNode(SC_NS + name)
        return pred_cache[name]

    def lit(val):
        if isinstance(val, bool):
            return ox.Literal("true" if val else "false", datatype=xsd_bool)
        if isinstance(val, int):
            return ox.Literal(str(val), datatype=xsd_int)
        if isinstance(val, float):
            return ox.Literal(repr(val), datatype=xsd_double)
        return ox.Literal(str(val), datatype=xsd_str)

    def unwrap(v):
        if v is None:
            return None
        if isinstance(v, ox.NamedNode):
            return v.value
        if isinstance(v, ox.Literal):
            if v.datatype == xsd_int:
                return int(v.value)
            if v.datatype == xsd_double:
                return float(v.value)
            if v.datatype == xsd_bool:
                return v.value == "true"
            return v.value
        return str(v)

    quads = []
    for n in pq.read_table(ds_dir / "nodes.parquet").to_pylist():
        s = ox.NamedNode(NODE_BASE + n["id"])
        quads.append(ox.Quad(s, rdf_type, pred(n["label"])))
        for col, val in n.items():
            if col == "label" or val is None:
                continue
            quads.append(ox.Quad(s, pred(col), lit(val)))
    for e in pq.read_table(ds_dir / "edges.parquet").to_pylist():
        src = ox.NamedNode(NODE_BASE + e["src"])
        dst = ox.NamedNode(NODE_BASE + e["dst"])
        et = e["type"]
        quads.append(ox.Quad(src, pred(et), dst))
        er = ox.NamedNode(f"{EDGE_BASE}{et}/{e['src']}/{e['dst']}")
        quads.append(ox.Quad(er, rdf_type, pred(f"{et}_Edge")))
        quads.append(ox.Quad(er, pred("edgeSrc"), src))
        quads.append(ox.Quad(er, pred("edgeDst"), dst))
        for col, val in e.items():
            if col in ("src", "dst", "type") or val is None:
                continue
            quads.append(ox.Quad(er, pred(col), lit(val)))
    store.extend(quads)
    print(f"[pyoxigraph {dataset}] loaded {len(quads)} triples in {time.perf_counter() - t0:.2f}s", flush=True)

    for q in spec.load()["queries"]:
        qid = q["id"]
        key = q.get("sparql_key") or q["key"]
        t1 = time.perf_counter()
        qres = store.query(q["sparql"])
        vars_ = [v.value for v in qres.variables]
        rows = [{vn: unwrap(sol[vn]) for vn in vars_} for sol in qres]
        sigs = normalize.signatures(rows, key)
        ok, detail = normalize.compare(sigs, expected_sparql["queries"][qid])
        ms = (time.perf_counter() - t1) * 1000
        print(f"[pyoxigraph {dataset}] {qid}: rows={len(rows)} correct={ok} ({ms:.1f}ms)", flush=True)
        if not ok:
            raise AssertionError(f"pyoxigraph mismatch on {dataset}/{qid}: {detail}")


def verify_rdflib_poc(expected_sparql: dict, skip_slow: bool = True) -> None:
    import pyarrow.parquet as pq
    from rdflib import Graph, Literal, Namespace, RDF, URIRef, XSD

    ds_dir = datasets.dataset_dir("poc")
    sc = Namespace(SC_NS)
    g = Graph()
    for n in pq.read_table(ds_dir / "nodes.parquet").to_pylist():
        s = URIRef(NODE_BASE + n["id"])
        g.add((s, RDF.type, sc[n["label"]]))
        for col, val in n.items():
            if col == "label" or val is None:
                continue
            lit = (Literal(val, datatype=XSD.boolean) if isinstance(val, bool)
                   else Literal(val, datatype=XSD.integer) if isinstance(val, int)
                   else Literal(val, datatype=XSD.double) if isinstance(val, float)
                   else Literal(val))
            g.add((s, sc[col], lit))
    for e in pq.read_table(ds_dir / "edges.parquet").to_pylist():
        src, dst, et = URIRef(NODE_BASE + e["src"]), URIRef(NODE_BASE + e["dst"]), e["type"]
        g.add((src, sc[et], dst))
        er = URIRef(f"{EDGE_BASE}{et}/{e['src']}/{e['dst']}")
        g.add((er, RDF.type, sc[f"{et}_Edge"]))
        g.add((er, sc["edgeSrc"], src))
        g.add((er, sc["edgeDst"], dst))
        for col, val in e.items():
            if col in ("src", "dst", "type") or val is None:
                continue
            lit = (Literal(val, datatype=XSD.boolean) if isinstance(val, bool)
                   else Literal(val, datatype=XSD.integer) if isinstance(val, int)
                   else Literal(val, datatype=XSD.double) if isinstance(val, float)
                   else Literal(val))
            g.add((er, sc[col], lit))

    def unwrap(v):
        if v is None:
            return None
        if hasattr(v, "toPython"):
            return v.toPython()
        return str(v)

    for q in spec.load()["queries"]:
        qid = q["id"]
        if skip_slow and qid in ("q2_topk_then_match", "q3_three_hop"):
            print(f"[rdflib poc] {qid}: skipped (rdflib pure-Python BGP unindexed join slow path; verified via pyoxigraph)", flush=True)
            continue
        key = q.get("sparql_key") or q["key"]
        t1 = time.perf_counter()
        res = g.query(q["sparql"])
        vars_ = [str(v) for v in res.vars]
        rows = [{vn: unwrap(row[vn]) for vn in vars_} for row in res]
        sigs = normalize.signatures(rows, key)
        ok, detail = normalize.compare(sigs, expected_sparql["queries"][qid])
        ms = (time.perf_counter() - t1) * 1000
        print(f"[rdflib poc] {qid}: rows={len(rows)} correct={ok} ({ms:.1f}ms)", flush=True)
        if not ok:
            raise AssertionError(f"rdflib mismatch on poc/{qid}: {detail}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--datasets", default="poc,s100k")
    ap.add_argument("--check-rdflib", action="store_true")
    ap.add_argument("--include-slow-rdflib", action="store_true")
    a = ap.parse_args()

    for ds in [d.strip() for d in a.datasets.split(",") if d.strip()]:
        out = derive_expected_sparql(ds)
        out_path = datasets.dataset_dir(ds) / "expected_sparql.json"
        out_path.write_text(json.dumps(out))
        print(f"wrote {out_path}", flush=True)
        verify_pyoxigraph(ds, out)
        if a.check_rdflib and ds == "poc":
            verify_rdflib_poc(out, skip_slow=not a.include_slow_rdflib)


if __name__ == "__main__":
    main()
