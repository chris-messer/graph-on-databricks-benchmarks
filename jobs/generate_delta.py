"""Databricks job: generate one dataset size on serverless Spark and write it as two typed Delta tables.

    {catalog}.{schema}.{prefix}nodes_{dataset}, {catalog}.{schema}.{prefix}edges_{dataset}

Same seeded generator as scripts/generate_datasets.py (graphbench/spark_gen.py replays it), so row counts and
contents match the earlier laptop-built datasets of the same name.
"""
from __future__ import annotations

import argparse
import json
import sys
import time


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True)
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--schema", required=True)
    ap.add_argument("--table-prefix", default="spark_")
    ap.add_argument("--repo-root", required=True, help="bundle files folder (holds graphbench/ and benchmarks/)")
    a = ap.parse_args()
    sys.path.insert(0, a.repo_root)

    from pyspark import cloudpickle
    from pyspark.sql import SparkSession

    import graphbench.graph_schema as gs
    import graphbench.spark_gen as sg
    import graphbench.supply_chain as sc
    from graphbench import spec

    for m in (gs, sc, sg):
        cloudpickle.register_pickle_by_value(m)

    spark = SparkSession.builder.getOrCreate()
    cfg = spec.dataset(a.dataset)
    k, seed = cfg["clusters"], spec.load()["generator"]["seed"]
    nodes_t, edges_t = gs.table_names(a.catalog, a.schema, a.dataset, prefix=a.table_prefix)
    parts = max(1, min(k, 256, k // 20 or 1))
    t0 = time.time()

    clusters = spark.range(k, numPartitions=parts)
    nodes = clusters.mapInArrow(sg.cluster_nodes(seed), sg.ddl(gs.NODE_COLUMNS))
    nodes.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(nodes_t)
    t_nodes = time.time() - t0

    intra = clusters.mapInArrow(sg.cluster_edges(seed), sg.ddl(gs.EDGE_COLUMNS))
    cross = spark.range(1, numPartitions=1).mapInArrow(sg.cross_edges(seed, k), sg.ddl(gs.EDGE_COLUMNS))
    intra.unionByName(cross).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(edges_t)
    t_all = time.time() - t0

    n = spark.table(nodes_t).count()
    e = spark.table(edges_t).count()
    props = {"graphbench.dataset": a.dataset, "graphbench.clusters": str(k), "graphbench.seed": str(seed),
             "graphbench.generator": spec.load()["generator"]["name"], "graphbench.build": "databricks_jobs"}
    tblprops = ", ".join(f"'{key}' = '{v}'" for key, v in props.items())
    for t in (nodes_t, edges_t):
        spark.sql(f"ALTER TABLE {t} SET TBLPROPERTIES ({tblprops})")
    print("GENERATE_RESULT " + json.dumps({"dataset": a.dataset, "clusters": k, "nodes": n, "edges": e,
                                           "partitions": parts, "nodes_s": round(t_nodes, 1),
                                           "total_s": round(t_all, 1)}))


if __name__ == "__main__":
    main()
