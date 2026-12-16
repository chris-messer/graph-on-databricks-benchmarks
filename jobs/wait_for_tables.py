"""Databricks job task: wait until a dataset's Delta tables are complete, so a dependent build task can run.

generate_delta.py sets the graphbench.* table properties only after both tables are written, nodes first, so the
property on the edges table marks the dataset as complete.
"""
from __future__ import annotations

import argparse
import time


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True)
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--schema", required=True)
    ap.add_argument("--table-prefix", default="spark_")
    ap.add_argument("--timeout-h", type=float, default=11.0)
    ap.add_argument("--poll-s", type=float, default=120.0)
    a = ap.parse_args()

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    table = f"{a.catalog}.{a.schema}.{a.table_prefix}edges_{a.dataset}"
    t0 = time.time()
    while True:
        try:
            props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
            if props.get("graphbench.build"):
                print(f"READY {a.dataset} after {(time.time() - t0) / 60:.1f} min")
                return
        except Exception as e:  # table not created yet
            if "TABLE_OR_VIEW_NOT_FOUND" not in str(e) and "not found" not in str(e).lower():
                raise
        if time.time() - t0 > a.timeout_h * 3600:
            raise SystemExit(f"{a.dataset} tables not complete after {a.timeout_h} h")
        time.sleep(a.poll_s)


if __name__ == "__main__":
    main()
