"""Databricks job: independent Spark SQL answers for two analysis-track algorithms, per dataset.

The graph is the one the NetworkX adapter builds for these algorithms: every node in spark_nodes_<ds>, plus the
undirected simple graph of spark_edges_<ds> (src <> dst, each unordered pair once).

- triangle_count: a three-way join over the ordered edge list (a < b < c); total_triangles,
  max_vertex_triangles and vertices_with_triangles.
- wcc: min-label propagation with pointer jumping until no label changes; component_count, largest and
  smallest component size, isolated vertices and the component size histogram.

Answers go to <catalog>.<schema>.analysis_sparksql_reference (one row per dataset and algorithm, the summary
as JSON with the NetworkX summary's field names), so app rows can be compared with graphbench.analysis.verify.
Label tables for each WCC iteration are written under {volume}/_tmp_sparksql_wcc/ and removed at the end.
"""
from __future__ import annotations

import argparse
import json
import shutil
import time
from datetime import datetime, timezone


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--datasets", required=True, help="comma-separated, smallest first")
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--schema", required=True)
    ap.add_argument("--volume", required=True)
    ap.add_argument("--table-prefix", default="spark_")
    ap.add_argument("--max-iterations", type=int, default=60)
    a = ap.parse_args()

    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = SparkSession.builder.getOrCreate()
    out = f"{a.catalog}.{a.schema}.analysis_sparksql_reference"
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {out} (dataset STRING, algorithm STRING, summary_json STRING,
                  nodes BIGINT, undirected_edges BIGINT, iterations INT, seconds DOUBLE, method STRING,
                  spark_version STRING, computed_at TIMESTAMP)
                  COMMENT 'Independent Spark SQL answers (triangle_count, wcc) for the analysis track'""")
    tmp_root = f"/Volumes/{a.catalog}/{a.schema}/{a.volume}/_tmp_sparksql_wcc"

    def save(ds, algo, summary, nodes, und, iters, secs, method):
        spark.sql(f"DELETE FROM {out} WHERE dataset = '{ds}' AND algorithm = '{algo}'")
        spark.createDataFrame([(ds, algo, json.dumps(summary), nodes, und, iters, secs, method, spark.version,
                                datetime.now(timezone.utc).replace(tzinfo=None))],
                              spark.table(out).schema).write.mode("append").saveAsTable(out)
        print(f"ANSWER {ds} {algo} {json.dumps(summary)[:300]} ({secs:.0f} s)", flush=True)

    for ds in [d for d in a.datasets.split(",") if d]:
        nodes_t = f"{a.catalog}.{a.schema}.{a.table_prefix}nodes_{ds}"
        edges_t = f"{a.catalog}.{a.schema}.{a.table_prefix}edges_{ds}"
        # undirected simple edges, each unordered pair once as (a, b) with a < b
        und = spark.sql(f"""SELECT DISTINCT least(src, dst) AS a, greatest(src, dst) AS b
                            FROM {edges_t} WHERE src <> dst""")
        verts = spark.sql(f"""SELECT id FROM {nodes_t} UNION SELECT src FROM {edges_t}
                              UNION SELECT dst FROM {edges_t}""")
        n_nodes, n_und = verts.count(), und.count()
        print(f"GRAPH {ds}: {n_nodes} vertices, {n_und} undirected simple edges", flush=True)

        # ---- triangle_count
        t0 = time.time()
        und.createOrReplaceTempView("und")
        tri = spark.sql("""SELECT e1.a AS x, e1.b AS y, e2.b AS z
                           FROM und e1 JOIN und e2 ON e1.b = e2.a
                           JOIN und e3 ON e3.a = e1.a AND e3.b = e2.b""")
        tri.createOrReplaceTempView("tri")
        per_v = spark.sql("""SELECT v, count(*) AS t FROM (SELECT x AS v FROM tri UNION ALL SELECT y FROM tri
                             UNION ALL SELECT z FROM tri) GROUP BY v""")
        agg = per_v.agg(F.coalesce(F.sum("t"), F.lit(0)).alias("s"), F.coalesce(F.max("t"), F.lit(0)).alias("m"),
                        F.count("*").alias("nv")).collect()[0]
        save(ds, "triangle_count", {"total_triangles": int(agg.s) // 3, "max_vertex_triangles": int(agg.m),
                                    "vertices_with_triangles": int(agg.nv)},
             n_nodes, n_und, None, time.time() - t0, "three-way join over ordered undirected simple edges")

        # ---- wcc
        t0 = time.time()
        both = und.select(F.col("a").alias("u"), F.col("b").alias("v")).union(
            und.select(F.col("b").alias("u"), F.col("a").alias("v")))
        labels = verts.select(F.col("id"), F.col("id").alias("lab"))
        it, path = 0, None
        while True:
            it += 1
            if it > a.max_iterations:
                raise RuntimeError(f"wcc did not converge in {a.max_iterations} iterations for {ds}")
            nbr = labels.join(both, labels.id == both.u).groupBy("v").agg(F.min("lab").alias("nlab"))
            step = labels.join(nbr, labels.id == nbr.v, "left").select(
                "id", F.least("lab", F.coalesce("nlab", "lab")).alias("lab"))
            jump = step.alias("s").join(step.alias("p"), F.col("s.lab") == F.col("p.id"), "left").select(
                F.col("s.id").alias("id"), F.least(F.col("s.lab"), F.coalesce(F.col("p.lab"), F.col("s.lab"))).alias("lab"))
            new_path = f"{tmp_root}/{ds}/iter_{it % 2}"
            jump.write.mode("overwrite").parquet(new_path)
            new = spark.read.parquet(new_path)
            changed = new.alias("n").join(labels.alias("o"), "id").where(F.col("n.lab") != F.col("o.lab")).count() \
                if it > 1 else 1
            print(f"WCC {ds} iteration {it}: {changed} labels changed", flush=True)
            labels, path = new, new_path
            if changed == 0:
                break
        sizes = labels.groupBy("lab").count()
        hist_rows = sizes.groupBy("count").agg(F.count("*").alias("k")).collect()
        hist = {str(r["count"]): int(r["k"]) for r in sorted(hist_rows, key=lambda r: r["count"])}
        comp = sum(hist.values())
        largest = max(int(k) for k in hist) if hist else 0
        save(ds, "wcc", {"component_count": comp, "largest_component_size": largest,
                         "smallest_component_size": min(int(k) for k in hist) if hist else 0,
                         "isolated_vertices": hist.get("1", 0), "size_histogram": hist},
             n_nodes, n_und, it, time.time() - t0, "min-label propagation with pointer jumping")
        shutil.rmtree(f"{tmp_root}/{ds}", ignore_errors=True)
    shutil.rmtree(tmp_root, ignore_errors=True)


if __name__ == "__main__":
    main()
