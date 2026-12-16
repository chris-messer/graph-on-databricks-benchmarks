"""Reference storage and tolerance-aware correctness checks for the analysis track.

Correctness rules follow benchmarks/analysis_spec.yaml:
- pagerank: L1-normalized top-k score max_abs_diff, top-k ID overlap, and rank correlation.
- wcc: exact component_count and exact size_histogram.
- louvain: non-deterministic labels; compare modularity within abs_tol and community_count within tolerance.
- bfs_shortest_paths: exact reachable_nodes, max_distance, and distance_histogram for every fixed source.
- triangle_count: exact total_triangles, max_vertex_triangles, and vertices_with_triangles.
- clustering_coefficient: average_clustering within float tolerance (1e-9) and exact nonzero_vertices.
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

from .. import datasets
from . import spec as analysis_spec

EXPECTED_FILENAME = "analysis_expected.json"


def summary_hash(algo_id: str, summary: dict) -> str:
    """Deterministic hash of canonical summary fields for quick comparison."""
    if algo_id == "wcc":
        payload = {"component_count": summary.get("component_count"),
                   "size_histogram": summary.get("size_histogram")}
    elif algo_id == "bfs_shortest_paths":
        payload = {
            src: {
                "reachable_nodes": info.get("reachable_nodes"),
                "max_distance": info.get("max_distance"),
                "distance_histogram": info.get("distance_histogram"),
            }
            for src, info in sorted((summary.get("per_source") or {}).items())
        }
    elif algo_id == "triangle_count":
        payload = {k: summary.get(k) for k in ("total_triangles", "max_vertex_triangles", "vertices_with_triangles")}
    elif algo_id == "clustering_coefficient":
        payload = {"average_clustering": round(float(summary.get("average_clustering", 0.0)), 9),
                   "nonzero_vertices": summary.get("nonzero_vertices")}
    elif algo_id == "pagerank":
        payload = [(x["id"], round(float(x["score"]), 6)) for x in (summary.get("top_k") or [])]
    elif algo_id == "louvain":
        payload = {"community_count": summary.get("community_count"),
                   "modularity": round(float(summary.get("modularity", 0.0)), 4)}
    else:
        payload = summary
    canon = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canon.encode()).hexdigest()[:24]


def load_expected(dataset_name: str) -> dict:
    try:
        datasets.ensure_local(dataset_name, (EXPECTED_FILENAME,))
    except Exception:
        pass
    p = datasets.dataset_dir(dataset_name) / EXPECTED_FILENAME
    if not p.exists():
        return {}
    try:
        return json.loads(p.read_text()).get("algorithms", {})
    except Exception:
        return {}


def write_expected(dataset_name: str, engine_name: str, engine_version: str, summaries: dict[str, dict],
                   out_path: Path | None = None) -> Path:
    target = out_path or (datasets.dataset_dir(dataset_name) / EXPECTED_FILENAME)
    target.parent.mkdir(parents=True, exist_ok=True)
    doc = {
        "spec_version": analysis_spec.load()["spec_version"],
        "track": "analysis",
        "dataset": dataset_name,
        "reference_engine": engine_name,
        "reference_engine_version": engine_version,
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "algorithms": {
            aid: {"summary": summ, "hash": summary_hash(aid, summ)}
            for aid, summ in summaries.items()
        },
    }
    target.write_text(json.dumps(doc, indent=2, sort_keys=True) + "\n")
    return target


def _spearman_list(a: list[float], b: list[float]) -> float:
    n = len(a)
    if n <= 1:
        return 1.0
    ra = sorted(range(n), key=lambda i: a[i])
    rb = sorted(range(n), key=lambda i: b[i])
    pos_a = [0.0] * n
    pos_b = [0.0] * n
    for rank, idx in enumerate(ra):
        pos_a[idx] = float(rank)
    for rank, idx in enumerate(rb):
        pos_b[idx] = float(rank)
    ma = sum(pos_a) / n
    mb = sum(pos_b) / n
    num = sum((pos_a[i] - ma) * (pos_b[i] - mb) for i in range(n))
    da = sum((pos_a[i] - ma) ** 2 for i in range(n)) ** 0.5
    db = sum((pos_b[i] - mb) ** 2 for i in range(n)) ** 0.5
    if da == 0.0 or db == 0.0:
        return 1.0 if all(abs(a[i] - b[i]) < 1e-12 for i in range(n)) else 0.0
    return num / (da * db)


def compare_summary(algo_id: str, summary: dict, expected_entry: dict | None,
                    algo_cfg: dict | None = None) -> tuple[bool | None, str, dict]:
    """Compare one algorithm's summary output against a reference entry.

    Returns (correct, correctness_flag, detail) matching benchmarks/results.schema.json.
    """
    if not expected_entry or "summary" not in expected_entry:
        return None, "unverified", {"reason": "no reference summary for this dataset/algorithm"}

    ref = expected_entry["summary"]
    cfg = (algo_cfg or analysis_spec.algorithm(algo_id)).get("correctness", {})
    detail: dict = {"oracle": "networkx_reference"}

    if algo_id == "pagerank":
        got_top = summary.get("top_k") or []
        ref_top = ref.get("top_k") or []
        got_map = {r["id"]: float(r["score"]) for r in got_top}
        ref_map = {r["id"]: float(r["score"]) for r in ref_top}
        k = max(len(ref_top), 1)
        shared = [nid for nid in ref_map if nid in got_map]
        overlap = len(shared) / k
        max_diff = max((abs(got_map[nid] - ref_map[nid]) for nid in shared), default=1.0)
        rho = _spearman_list([got_map[nid] for nid in shared], [ref_map[nid] for nid in shared]) if len(shared) >= 2 else 0.0
        ok = (
            overlap >= float(cfg.get("top_k_min_overlap", 0.85))
            and max_diff <= float(cfg.get("top_k_max_abs_diff", 1e-3))
            and rho >= float(cfg.get("spearman_min", 0.95))
        )
        detail.update({
            "top_k_overlap": round(overlap, 4),
            "shared_top_k_max_abs_diff": round(max_diff, 9),
            "shared_top_k_spearman": round(rho, 6),
        })
        return ok, ("correct" if ok else "silent_wrong_answer"), detail

    if algo_id == "wcc":
        got_hist = {str(k): int(v) for k, v in (summary.get("size_histogram") or {}).items()}
        ref_hist = {str(k): int(v) for k, v in (ref.get("size_histogram") or {}).items()}
        ok = (int(summary.get("component_count", -1)) == int(ref.get("component_count", -2))
              and got_hist == ref_hist)
        detail.update({
            "expected_component_count": ref.get("component_count"),
            "got_component_count": summary.get("component_count"),
            "histogram_match": got_hist == ref_hist,
        })
        return ok, ("correct" if ok else "silent_wrong_answer"), detail

    if algo_id == "louvain":
        got_q = float(summary.get("modularity", 0.0))
        ref_q = float(ref.get("modularity", 0.0))
        got_c = int(summary.get("community_count", 0))
        ref_c = int(ref.get("community_count", 0))
        q_tol = float(cfg.get("modularity_abs_tol", 0.05))
        c_rel_tol = float(cfg.get("community_count_rel_tol", 0.50))
        c_abs_min = int(cfg.get("community_count_min_abs_tol", 5))
        q_diff = abs(got_q - ref_q)
        c_diff = abs(got_c - ref_c)
        c_allowed = max(c_abs_min, int(round(max(ref_c, 1) * c_rel_tol)))
        ok = (q_diff <= q_tol) and (c_diff <= c_allowed)
        detail.update({
            "expected_modularity": round(ref_q, 6),
            "got_modularity": round(got_q, 6),
            "modularity_abs_diff": round(q_diff, 6),
            "expected_community_count": ref_c,
            "got_community_count": got_c,
            "community_count_allowed_diff": c_allowed,
        })
        return ok, ("correct" if ok else "silent_wrong_answer"), detail

    if algo_id == "bfs_shortest_paths":
        got_ps = summary.get("per_source") or {}
        ref_ps = ref.get("per_source") or {}
        mismatches = {}
        for src, ref_s in ref_ps.items():
            got_s = got_ps.get(src)
            if not got_s:
                mismatches[src] = "missing_source"
                continue
            gh = {str(k): int(v) for k, v in (got_s.get("distance_histogram") or {}).items()}
            rh = {str(k): int(v) for k, v in (ref_s.get("distance_histogram") or {}).items()}
            if (int(got_s.get("reachable_nodes", -1)) != int(ref_s.get("reachable_nodes", -2))
                    or int(got_s.get("max_distance", -1)) != int(ref_s.get("max_distance", -2))
                    or gh != rh):
                mismatches[src] = {
                    "got_reachable": got_s.get("reachable_nodes"),
                    "expected_reachable": ref_s.get("reachable_nodes"),
                    "got_max_distance": got_s.get("max_distance"),
                    "expected_max_distance": ref_s.get("max_distance"),
                }
        ok = (len(mismatches) == 0 and set(got_ps) == set(ref_ps))
        detail.update({"sources_checked": len(ref_ps), "mismatches": mismatches})
        return ok, ("correct" if ok else "silent_wrong_answer"), detail

    if algo_id == "triangle_count":
        fields = ("total_triangles", "max_vertex_triangles", "vertices_with_triangles")
        ok = all(int(summary.get(f, -1)) == int(ref.get(f, -2)) for f in fields)
        detail.update({f: {"got": summary.get(f), "expected": ref.get(f)} for f in fields})
        return ok, ("correct" if ok else "silent_wrong_answer"), detail

    if algo_id == "clustering_coefficient":
        tol = float(cfg.get("abs_tol", 1e-9))
        got_avg = float(summary.get("average_clustering", 0.0))
        ref_avg = float(ref.get("average_clustering", 0.0))
        got_nz = int(summary.get("nonzero_vertices", -1))
        ref_nz = int(ref.get("nonzero_vertices", -2))
        ok = (abs(got_avg - ref_avg) <= tol) and (got_nz == ref_nz)
        detail.update({
            "got_average_clustering": got_avg,
            "expected_average_clustering": ref_avg,
            "abs_diff": abs(got_avg - ref_avg),
            "got_nonzero_vertices": got_nz,
            "expected_nonzero_vertices": ref_nz,
        })
        return ok, ("correct" if ok else "silent_wrong_answer"), detail

    return None, "unverified", {"reason": f"unknown algorithm {algo_id}"}
