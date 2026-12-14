#!/usr/bin/env python
"""Let the benchmark-runner app's service principal read the benchmark Delta tables.

The bundle grants the app the volume and the warehouse; Delta tables are created after deploy, so this grants
USE SCHEMA + SELECT on the whole scratch schema instead. Run once after the first `databricks bundle deploy`.
"""
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from graphbench import warehouse  # noqa: E402

APP_NAME = os.environ.get("GRAPHBENCH_APP_NAME", "graph-bench-runner")


def main():
    w = warehouse.workspace_client()
    sp = w.apps.get(APP_NAME).service_principal_client_id
    catalog, schema = warehouse.catalog_schema()
    warehouse.execute(f"GRANT USE SCHEMA, SELECT ON SCHEMA {catalog}.{schema} TO `{sp}`")
    print(f"granted USE SCHEMA, SELECT on {catalog}.{schema} to the {APP_NAME} service principal")


if __name__ == "__main__":
    main()
