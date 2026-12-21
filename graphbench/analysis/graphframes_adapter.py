"""GraphFrames analysis-track adapter (PySpark + GraphFrames JVM core on classic Spark clusters).

Reads typed Delta tables (<catalog>.<schema>.spark_nodes_<ds> and spark_edges_<ds>) and runs
GraphFrames whole-graph algorithms:
- pagerank: directed PageRank (resetProbability=0.15, tol=1e-7 or fixed maxIter)
- wcc: connectedComponents (two_phase with AQE broadcastThreshold=-1, or randomized_contraction)
- bfs_shortest_paths: directed shortestPaths on g.as_reversed() from the 5 fixed Cluster-0 sources
- triangle_count: exact triangleCount on the undirected simple graph
- clustering_coefficient: derived from triangleCount() and undirected degrees (2*t / (k*(k-1)))
- louvain: explicitly unsupported (GraphFrames has labelPropagation only, not modularity Louvain)
"""
from __future__ import annotations

import importlib.metadata
import os
import time
from dataclasses import dataclass, field

from .. import compute
from ..adapters.base import Adapter, Unsupported
from . import spec as analysis_spec


@dataclass
class AnalysisRunResult:
    summary: dict
    e2e_ms: float
    engine_ms: float
    rows: int
    extra: dict = field(default_factory=dict)


def _driver_spark_meta(spark) -> dict:
    sc = spark.sparkContext
    conf = sc.getConf()
    dbr = os.environ.get("DATABRICKS_RUNTIME_VERSION")
    return {
        "spark_version": spark.version,
        "dbr_version": dbr,
        "spark_master": conf.get("spark.master", None),
    }


def _safe_unpersist(obj) -> None:
    if obj is None:
        return
    try:
        obj.unpersist()
    except Exception:
        pass


def run_pagerank(spark, g_di, params: dict) -> tuple[dict, float, float, dict, list]:
    from pyspark.sql import functions as F

    reset_prob = float(params.get("reset_probability", 0.15))
    tol = params.get("tol")
    max_iter = params.get("max_iter")
    top_k = int(params.get("top_k", 20))
    use_tol = params.get("gf_use_tol", True)

    t0 = time.perf_counter()
    if use_tol and tol is not None:
        pr_g = g_di.pageRank(resetProbability=reset_prob, tol=float(tol))
        pr_mode = f"tol={float(tol)}"
    else:
        iters = int(max_iter or 30)
        pr_g = g_di.pageRank(resetProbability=reset_prob, maxIter=iters)
        pr_mode = f"maxIter={iters}"

    pr_v = pr_g.vertices.select("id", F.col("pagerank").cast("double").alias("pagerank")).cache()
    n_scored = pr_v.count()
    engine_ms = round((time.perf_counter() - t0) * 1000, 3)

    t_sum = time.perf_counter()
    agg = pr_v.agg(
        F.sum("pagerank").alias("raw_sum"),
        F.max("pagerank").alias("max_r"),
        F.min("pagerank").alias("min_r"),
    ).collect()[0]
    raw_sum = float(agg["raw_sum"] or 0.0)
    max_r = float(agg["max_r"] or 0.0)
    min_r = float(agg["min_r"] or 0.0)
    top_rows = pr_v.orderBy(F.desc("pagerank"), F.asc("id")).limit(top_k).collect()
    summary_ms = round((time.perf_counter() - t_sum) * 1000, 3)

    norm = (lambda x: x / raw_sum) if raw_sum > 0 else (lambda _x: 0.0)
    summary = {
        "raw_rank_sum": round(raw_sum, 9),
        "normalized_rank_sum": round(1.0 if raw_sum > 0 else 0.0, 9),
        "max_rank": round(norm(max_r), 10),
        "min_rank": round(norm(min_r), 10),
        "top_k": [{"id": r["id"], "score": round(norm(float(r["pagerank"])), 10)} for r in top_rows],
    }
    extra = {
        "pagerank_mode": pr_mode,
        "nodes_scored": int(n_scored),
        "wall_ms": engine_ms,
        "summary_ms": summary_ms,
    }
    return summary, engine_ms, round(engine_ms + summary_ms, 3), extra, [pr_v, pr_g.vertices, pr_g.edges]


def run_wcc(spark, g_un, n_nodes: int, params: dict) -> tuple[dict, float, float, dict, list]:
    from pyspark.sql import functions as F
    from pyspark.storagelevel import StorageLevel

    top_k = int(params.get("top_k_sizes", 10))
    wcc_algo = str(params.get("gf_wcc_algorithm", "two_phase"))
    checkpoint_interval = int(params.get("gf_checkpoint_interval", 2))
    broadcast_threshold = int(params.get("gf_broadcast_threshold", -1))
    use_local = bool(params.get("gf_use_local_checkpoints", False))

    t0 = time.perf_counter()
    cc_df = g_un.connectedComponents(
        algorithm=wcc_algo,
        checkpointInterval=checkpoint_interval,
        broadcastThreshold=broadcast_threshold,
        use_local_checkpoints=use_local,
        storage_level=StorageLevel.MEMORY_AND_DISK_DESER,
    )
    n_cc = cc_df.count()
    engine_ms = round((time.perf_counter() - t0) * 1000, 3)

    t_sum = time.perf_counter()
    comp_sizes = cc_df.groupBy("component").agg(F.count("*").alias("sz"))
    hist_rows = comp_sizes.groupBy("sz").agg(F.count("*").alias("cnt")).collect()
    top_rows = comp_sizes.orderBy(F.desc("sz")).limit(top_k).collect()
    summary_ms = round((time.perf_counter() - t_sum) * 1000, 3)

    hist = {str(int(r["sz"])): int(r["cnt"]) for r in sorted(hist_rows, key=lambda r: int(r["sz"]))}
    comp_count = sum(hist.values())
    largest = max(int(k) for k in hist) if hist else 0
    smallest = min(int(k) for k in hist) if hist else 0
    top_sizes = [int(r["sz"]) for r in top_rows]
    summary = {
        "component_count": int(comp_count),
        "largest_component_size": int(largest),
        "smallest_component_size": int(smallest),
        "largest_component_fraction": round((largest / n_nodes) if (largest and n_nodes) else 0.0, 6),
        "isolated_vertices": int(hist.get("1", 0)),
        "top_component_sizes": top_sizes,
        "size_histogram": hist,
    }
    extra = {
        "wcc_algorithm": wcc_algo,
        "broadcast_threshold": broadcast_threshold,
        "use_local_checkpoints": use_local,
        "rows_assigned": int(n_cc),
        "wall_ms": engine_ms,
        "summary_ms": summary_ms,
    }
    return summary, engine_ms, round(engine_ms + summary_ms, 3), extra, [cc_df]


def run_bfs_shortest_paths(spark, g_di, params: dict) -> tuple[dict, float, float, dict, list]:
    from pyspark.sql import functions as F
    from pyspark.storagelevel import StorageLevel

    sources = list(params.get("sources") or ["PLT-01", "PRD-001", "SUP-001", "DC-01", "CUS-0001"])
    directed = bool(params.get("directed", True))
    sp_algo = str(params.get("gf_sp_algorithm", "graphx"))
    checkpoint_interval = int(params.get("gf_checkpoint_interval", 2))
    use_local = bool(params.get("gf_use_local_checkpoints", False))

    # GraphFrames shortestPaths computes paths *from every vertex to landmarks*.
    # Reversing directed edges computes outgoing shortest paths *from each source landmark to every vertex*.
    g_search = g_di.as_reversed() if directed else g_di.as_undirected()

    t0 = time.perf_counter()
    sp_df = g_search.shortestPaths(
        landmarks=sources,
        algorithm=sp_algo,
        use_local_checkpoints=use_local,
        checkpoint_interval=checkpoint_interval,
        storage_level=StorageLevel.MEMORY_AND_DISK_DESER,
        is_directed=True,
    )
    n_sp = sp_df.count()
    engine_ms = round((time.perf_counter() - t0) * 1000, 3)

    t_sum = time.perf_counter()
    exploded = sp_df.select(F.explode("distances").alias("src", "dist"))
    hist_rows = exploded.groupBy("src", "dist").agg(F.count("*").alias("cnt")).collect()
    summary_ms = round((time.perf_counter() - t_sum) * 1000, 3)

    per_src_hist: dict[str, dict[int, int]] = {s: {} for s in sources}
    for r in hist_rows:
        s = r["src"]
        if s in per_src_hist:
            per_src_hist[s][int(r["dist"])] = int(r["cnt"])

    per_source = {}
    total_pairs = 0
    for s in sources:
        dmap = per_src_hist[s]
        cnt = sum(dmap.values())
        total_pairs += cnt
        max_d = max(dmap) if dmap else -1
        mean_d = (sum(d * c for d, c in dmap.items()) / cnt) if cnt else 0.0
        per_source[s] = {
            "reachable_nodes": int(cnt),
            "max_distance": int(max_d),
            "mean_distance": round(float(mean_d), 6),
            "distance_histogram": {str(d): int(c) for d, c in sorted(dmap.items())},
        }

    summary = {
        "total_reachable_pairs": int(total_pairs),
        "per_source": per_source,
    }
    extra = {
        "sp_algorithm": sp_algo,
        "directed": directed,
        "use_local_checkpoints": use_local,
        "sources_count": len(sources),
        "vertices_processed": int(n_sp),
        "wall_ms": engine_ms,
        "summary_ms": summary_ms,
    }
    return summary, engine_ms, round(engine_ms + summary_ms, 3), extra, [sp_df]


def run_triangle_count(spark, g_un, params: dict) -> tuple[dict, float, float, dict, list]:
    from pyspark.sql import functions as F
    from pyspark.storagelevel import StorageLevel

    t0 = time.perf_counter()
    tc_df = g_un.triangleCount(
        storage_level=StorageLevel.MEMORY_AND_DISK_DESER,
        algorithm="exact",
    ).cache()
    n_tc = tc_df.count()
    engine_ms = round((time.perf_counter() - t0) * 1000, 3)

    t_sum = time.perf_counter()
    agg = tc_df.agg(
        F.coalesce(F.sum(F.col("count").cast("bigint")), F.lit(0)).alias("s"),
        F.coalesce(F.max(F.col("count").cast("bigint")), F.lit(0)).alias("m"),
        F.sum(F.when(F.col("count") > 0, F.lit(1)).otherwise(F.lit(0))).alias("nv"),
    ).collect()[0]
    summary_ms = round((time.perf_counter() - t_sum) * 1000, 3)

    summary = {
        "total_triangles": int(agg["s"] or 0) // 3,
        "max_vertex_triangles": int(agg["m"] or 0),
        "vertices_with_triangles": int(agg["nv"] or 0),
    }
    extra = {
        "triangle_algorithm": "exact",
        "vertices_counted": int(n_tc),
        "wall_ms": engine_ms,
        "summary_ms": summary_ms,
    }
    return summary, engine_ms, round(engine_ms + summary_ms, 3), extra, [tc_df]


def run_clustering_coefficient(spark, g_un, n_nodes: int, params: dict) -> tuple[dict, float, float, dict, list]:
    from pyspark.sql import functions as F
    from pyspark.storagelevel import StorageLevel

    t0 = time.perf_counter()
    tc_df = g_un.triangleCount(
        storage_level=StorageLevel.MEMORY_AND_DISK_DESER,
        algorithm="exact",
    )
    deg_df = g_un.degrees
    cc_df = (
        g_un.vertices.select("id")
        .join(tc_df.select("id", F.col("count").cast("double").alias("t")), "id", "left")
        .join(deg_df.select("id", F.col("degree").cast("double").alias("k")), "id", "left")
        .select(
            "id",
            F.when(
                (F.col("k").isNotNull()) & (F.col("k") >= 2.0),
                (2.0 * F.coalesce(F.col("t"), F.lit(0.0))) / (F.col("k") * (F.col("k") - 1.0)),
            )
            .otherwise(F.lit(0.0))
            .alias("cc"),
        )
        .cache()
    )
    n_cc = cc_df.count()
    engine_ms = round((time.perf_counter() - t0) * 1000, 3)

    t_sum = time.perf_counter()
    agg = cc_df.agg(
        F.coalesce(F.sum("cc"), F.lit(0.0)).alias("sum_cc"),
        F.coalesce(F.max("cc"), F.lit(0.0)).alias("max_cc"),
        F.sum(F.when(F.col("cc") > 0.0, F.lit(1)).otherwise(F.lit(0))).alias("nz"),
    ).collect()[0]
    summary_ms = round((time.perf_counter() - t_sum) * 1000, 3)

    denom = n_cc if n_cc > 0 else n_nodes
    avg_cc = float(agg["sum_cc"] or 0.0) / denom if denom else 0.0
    summary = {
        "average_clustering": round(avg_cc, 9),
        "max_clustering": round(float(agg["max_cc"] or 0.0), 9),
        "nonzero_vertices": int(agg["nz"] or 0),
    }
    extra = {
        "derived": True,
        "derived_from": "triangleCount(exact) + undirected degrees",
        "vertices_scored": int(n_cc),
        "wall_ms": engine_ms,
        "summary_ms": summary_ms,
    }
    return summary, engine_ms, round(engine_ms + summary_ms, 3), extra, [cc_df, tc_df]


def crosscheck_bfs_bellman(sp_df, e_di, sources: list[str]) -> dict:
    """Exact Bellman shortest-path optimality certificate via a single Spark SQL join over directed edges."""
    from pyspark.sql import functions as F

    # Check d(s) == 0 for every fixed source and verify no negative distances exist.
    self_rows = sp_df.filter(F.col("id").isin(sources)).select("id", "distances").collect()
    self_map = {r["id"]: (r["distances"] or {}) for r in self_rows}
    self_zero_ok = all(self_map.get(s, {}).get(s) == 0 for s in sources)

    # Project d0..dK columns for each source.
    proj = [F.col("id")] + [F.col("distances").getItem(s).cast("int").alias(f"d_{i}") for i, s in enumerate(sources)]
    sp_proj = sp_df.select(*proj)

    reach_agg = [F.sum(F.when(F.col(f"d_{i}").isNotNull(), 1).otherwise(0)).alias(f"r_{i}") for i in range(len(sources))]
    neg_agg = [F.sum(F.when(F.col(f"d_{i}") < 0, 1).otherwise(0)).alias(f"neg_{i}") for i in range(len(sources))]
    reach_row = sp_proj.agg(*(reach_agg + neg_agg)).collect()[0]
    if any(int(reach_row[f"neg_{i}"] or 0) > 0 for i in range(len(sources))):
        self_zero_ok = False

    # Single scan over directed edges joined to endpoint distance vectors.
    joined = (
        e_di.alias("e")
        .join(sp_proj.alias("u"), F.col("e.src") == F.col("u.id"), "inner")
        .join(sp_proj.alias("v"), F.col("e.dst") == F.col("v.id"), "inner")
    )
    ub_exprs = [
        F.sum(
            F.when(
                F.col(f"u.d_{i}").isNotNull()
                & (F.col(f"v.d_{i}").isNull() | (F.col(f"v.d_{i}") > F.col(f"u.d_{i}") + 1)),
                F.lit(1),
            ).otherwise(F.lit(0))
        ).alias(f"ub_{i}")
        for i in range(len(sources))
    ]
    ub_row = joined.agg(*ub_exprs).collect()[0]
    upper_bound_violations = sum(int(ub_row[f"ub_{i}"] or 0) for i in range(len(sources)))

    # Witness check: for every reached node v != s (d_v > 0), count distinct (source_idx, v.id) having u -> v with d_u = d_v - 1.
    witness_pairs = joined.select(
        F.explode(
            F.array(
                *[
                    F.when(
                        F.col(f"u.d_{i}").isNotNull() & (F.col(f"v.d_{i}") == F.col(f"u.d_{i}") + 1),
                        F.struct(F.lit(i).alias("k"), F.col("v.id").alias("vid")),
                    )
                    for i in range(len(sources))
                ]
            )
        ).alias("pair")
    ).where(F.col("pair").isNotNull())
    witnessed_rows = (
        witness_pairs.select(F.col("pair.k").alias("k"), F.col("pair.vid").alias("vid"))
        .dropDuplicates(["k", "vid"])
        .groupBy("k")
        .agg(F.count("*").alias("w"))
        .collect()
    )
    w_map = {int(r["k"]): int(r["w"]) for r in witnessed_rows}
    unwitnessed_nodes = sum(max(0, (int(reach_row[f"r_{i}"] or 0) - 1) - w_map.get(i, 0)) for i in range(len(sources)))

    ok = bool(self_zero_ok and upper_bound_violations == 0 and unwitnessed_nodes == 0)
    return {
        "bellman_certificate_ok": ok,
        "self_zero_ok": self_zero_ok,
        "upper_bound_violations": int(upper_bound_violations),
        "unwitnessed_nodes": int(unwitnessed_nodes),
    }


def crosscheck_wcc_invariants(cc_df, e_un, n_nodes: int, got_isolated: int) -> dict:
    from pyspark.sql import functions as F

    assigned = cc_df.where(F.col("component").isNotNull()).count()
    vertex_sum_matches_n = (assigned == n_nodes)
    cc_u = cc_df.select(F.col("id").alias("_u_id"), F.col("component").alias("cu"))
    cc_v = cc_df.select(F.col("id").alias("_v_id"), F.col("component").alias("cv"))
    cut_edges = (
        e_un.alias("e")
        .join(cc_u, F.col("e.src") == F.col("_u_id"), "inner")
        .join(cc_v, F.col("e.dst") == F.col("_v_id"), "inner")
        .where(F.col("cu") != F.col("cv"))
        .count()
    )
    non_isolated = e_un.select(F.col("src").alias("id")).union(e_un.select(F.col("dst").alias("id"))).distinct()
    sql_isolated = cc_df.select("id").join(non_isolated, "id", "left_anti").count()
    ok = bool(vertex_sum_matches_n and cut_edges == 0 and sql_isolated == got_isolated)
    return {
        "sql_invariants_ok": ok,
        "vertex_sum_matches_n": vertex_sum_matches_n,
        "cut_edges": int(cut_edges),
        "sql_isolated_vertices": int(sql_isolated),
    }


def crosscheck_triangles_sql(e_un) -> int:
    from pyspark.sql import functions as F

    # Canonical undirected simple edges e_un have src < dst
    tri_cnt = (
        e_un.alias("e1")
        .join(e_un.alias("e2"), F.col("e1.dst") == F.col("e2.src"), "inner")
        .join(e_un.alias("e3"), (F.col("e3.src") == F.col("e1.src")) & (F.col("e3.dst") == F.col("e2.dst")), "inner")
        .count()
    )
    return int(tri_cnt)


class GraphFramesAnalysisClassic(Adapter):
    name = "graphframes_classic"
    product = "GraphFrames"
    license = "Apache-2.0"
    supported_queries = {"pagerank", "wcc", "bfs_shortest_paths", "triangle_count", "clustering_coefficient"}
    in_process = False
    supports_reload = False
    known_issues = {
        "pagerank": (
            "GraphFrames pageRank() accepts either maxIter or tol, not both; "
            "benchmark uses maxIter=30 from analysis_spec.yaml."
        ),
        "clustering_coefficient": (
            "Derived from GraphFrames triangleCount() + undirected degrees (2*t/(k*(k-1))); "
            "GraphFrames has no built-in localClusteringCoefficient API."
        ),
        "bfs_shortest_paths": (
            "GraphFrames shortestPaths(algorithm='graphx') computes directed paths toward landmarks; "
            "adapter reverses edges via as_reversed() to compute outgoing shortest paths from the 5 fixed sources."
        ),
    }

    def __init__(
        self,
        catalog: str | None = None,
        schema: str = "graph_bench",
        table_prefix: str = "spark_",
        spark=None,
        cluster_meta: dict | None = None,
        extra_params: dict | None = None,
    ):
        self.catalog = catalog or os.environ.get("GRAPHBENCH_CATALOG")
        self.schema = schema or os.environ.get("GRAPHBENCH_SCHEMA", "graph_bench")
        self.table_prefix = table_prefix
        self._spark = spark
        self._cluster_meta = dict(cluster_meta or {})
        self._extra_params = dict(extra_params or {})
        self.dataset: str | None = None
        self.g_di = None
        self.g_un = None
        self.v_df = None
        self.e_di = None
        self.e_un = None
        self.n_nodes: int = 0
        self._last_persisted: list = []
        self.last_output_df = None

    def _get_spark(self):
        if self._spark is None:
            from pyspark.sql import SparkSession

            self._spark = SparkSession.builder.getOrCreate()
        return self._spark

    def version(self) -> str:
        try:
            return importlib.metadata.version("graphframes-py")
        except Exception:
            try:
                import graphframes

                return getattr(graphframes, "__version__", "unknown")
            except Exception:
                return "unknown"

    def compute(self) -> dict:
        base = compute.local_descriptor()
        meta = dict(self._cluster_meta)
        try:
            spark = self._get_spark()
            meta.update({k: v for k, v in _driver_spark_meta(spark).items() if v is not None})
        except Exception:
            pass
        return {
            "location": "classic_spark_job",
            **meta,
            "driver_memory_limit_mb": base.get("memory_limit_mb"),
            "driver_cpu_count": base.get("cpu_count"),
            "os": base.get("os"),
            "arch": base.get("arch"),
            "python": base.get("python"),
        }

    def supports(self, query: dict) -> tuple[bool, str | None]:
        aid = query["id"] if isinstance(query, dict) else query
        if aid == "louvain":
            return False, (
                "GraphFrames does not implement Louvain modularity community detection "
                "(provides labelPropagation only, which optimizes label consensus rather than modularity)."
            )
        return super().supports(query)

    def setup(self, dataset: str) -> dict:
        from graphframes import GraphFrame
        from pyspark.sql import functions as F
        from pyspark.storagelevel import StorageLevel

        if not self.catalog:
            raise ValueError("catalog must be set via constructor or GRAPHBENCH_CATALOG")
        spark = self._get_spark()
        self.dataset = dataset

        nodes_t = f"{self.catalog}.{self.schema}.{self.table_prefix}nodes_{dataset}"
        edges_t = f"{self.catalog}.{self.schema}.{self.table_prefix}edges_{dataset}"

        t0 = time.perf_counter()
        partitions = int(self._extra_params.get("gf_partitions") or 0)
        if partitions > 0:
            spark.conf.set("spark.sql.shuffle.partitions", str(partitions))

        raw_nodes = spark.table(nodes_t).select("id")
        raw_edges = spark.table(edges_t).select("src", "dst")

        v_df = raw_nodes.dropDuplicates(["id"])
        e_di = raw_edges.dropDuplicates(["src", "dst"])
        e_un = (
            raw_edges.where(F.col("src") != F.col("dst"))
            .select(F.least("src", "dst").alias("src"), F.greatest("src", "dst").alias("dst"))
            .dropDuplicates(["src", "dst"])
        )
        if partitions > 0:
            v_df = v_df.repartition(partitions, "id")
            e_di = e_di.repartition(partitions, "src")
            e_un = e_un.repartition(partitions, "src")

        v_df = v_df.persist(StorageLevel.MEMORY_AND_DISK)
        e_di = e_di.persist(StorageLevel.MEMORY_AND_DISK)
        e_un = e_un.persist(StorageLevel.MEMORY_AND_DISK)

        n_nodes = int(v_df.count())
        raw_edge_count = int(raw_edges.count())
        self_loops = int(raw_edges.where(F.col("src") == F.col("dst")).count())
        di_edges = int(e_di.count())
        un_edges = int(e_un.count())
        load_ms = self.now_ms(t0)

        self.v_df = v_df
        self.e_di = e_di
        self.e_un = e_un
        self.n_nodes = n_nodes
        self.g_di = GraphFrame(v_df, e_di)
        self.g_un = GraphFrame(v_df, e_un)
        return {
            "track": "analysis",
            "load_ms": load_ms,
            "nodes": n_nodes,
            "edges": raw_edge_count,
            "self_loops": self_loops,
            "directed_unique_edges": di_edges,
            "undirected_simple_edges": un_edges,
            "summary": {
                "nodes": n_nodes,
                "edges": raw_edge_count,
                "self_loops": self_loops,
            },
        }

    def release_last(self) -> None:
        for obj in self._last_persisted:
            _safe_unpersist(obj)
        self._last_persisted = []
        self.last_output_df = None

    def run_analysis(self, algo: dict) -> AnalysisRunResult:
        aid = algo["id"]
        ok, reason = self.supports(algo)
        if not ok:
            raise Unsupported(reason or f"{aid} not supported")
        self.release_last()

        spark = self._get_spark()
        params = {**(algo.get("parameters") or {}), **self._extra_params}
        if aid == "pagerank":
            summary, engine_ms, e2e_ms, extra, persisted = run_pagerank(spark, self.g_di, params)
        elif aid == "wcc":
            summary, engine_ms, e2e_ms, extra, persisted = run_wcc(spark, self.g_un, self.n_nodes, params)
        elif aid == "bfs_shortest_paths":
            summary, engine_ms, e2e_ms, extra, persisted = run_bfs_shortest_paths(spark, self.g_di, params)
        elif aid == "triangle_count":
            summary, engine_ms, e2e_ms, extra, persisted = run_triangle_count(spark, self.g_un, params)
        elif aid == "clustering_coefficient":
            summary, engine_ms, e2e_ms, extra, persisted = run_clustering_coefficient(
                spark, self.g_un, self.n_nodes, params
            )
        else:
            raise Unsupported(f"unknown algorithm {aid}")

        self._last_persisted = persisted
        self.last_output_df = persisted[0] if persisted else None
        return AnalysisRunResult(
            summary=summary,
            e2e_ms=e2e_ms,
            engine_ms=engine_ms,
            rows=self.n_nodes,
            extra={"summary": summary, **extra},
        )

    def teardown(self) -> None:
        self.release_last()
        _safe_unpersist(self.e_un)
        _safe_unpersist(self.e_di)
        _safe_unpersist(self.v_df)
        self.g_di = None
        self.g_un = None
        self.v_df = None
        self.e_di = None
        self.e_un = None
