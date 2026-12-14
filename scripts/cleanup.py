#!/usr/bin/env python
"""Remove large scratch data for the given datasets: Delta tables and/or dataset files in the volume.

Everything removed here is regenerated deterministically by scripts/generate_datasets.py.

    python scripts/cleanup.py --datasets s400k,s1m,s2m --tables --volume-files
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from graphbench import datasets, warehouse  # noqa: E402
from graphbench.graph_schema import table_names  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--datasets", required=True)
    ap.add_argument("--tables", action="store_true", help="drop nodes_<ds> / edges_<ds> Delta tables")
    ap.add_argument("--volume-files", action="store_true", help="delete <volume>/datasets/<ds>/ files")
    a = ap.parse_args()
    catalog, schema = warehouse.catalog_schema()
    vol = os.environ.get("GRAPHBENCH_VOLUME", f"/Volumes/{catalog}/{schema}/bench")
    w = warehouse.workspace_client()
    for ds in a.datasets.split(","):
        if a.tables:
            for t in table_names(catalog, schema, ds):
                warehouse.execute(f"DROP TABLE IF EXISTS {t}")
                print(f"dropped {t}")
        if a.volume_files:
            for f in datasets.FILES:
                try:
                    w.files.delete(f"{vol}/datasets/{ds}/{f}")
                    print(f"deleted {vol}/datasets/{ds}/{f}")
                except Exception as e:
                    print(f"skip {f}: {type(e).__name__}")
            try:
                w.files.delete_directory(f"{vol}/datasets/{ds}")
            except Exception:
                pass


if __name__ == "__main__":
    main()
