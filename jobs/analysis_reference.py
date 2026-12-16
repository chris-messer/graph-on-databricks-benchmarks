"""Databricks job: build the analysis track's NetworkX reference summaries (analysis_expected.json) per dataset.

For each dataset, in order, NetworkX (networkx_analysis_local) runs every algorithm once on the dataset's Parquet
from the volume, in a child process, and the summaries go to {volume}/{dataset_root}/{dataset}/analysis_expected.json.
The apps' analysis rows compare against that file (correctness basis "networkx_reference"). One dataset at a time,
so the driver holds one graph; NetworkX needs about 7 GB per million nodes here.
"""
from __future__ import annotations

import argparse
import io
import json
import os
import shutil
import sys
import time


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--datasets", required=True, help="comma-separated, smallest first")
    ap.add_argument("--volume", required=True, help="/Volumes/<catalog>/<schema>/<volume>")
    ap.add_argument("--dataset-root", default="datasets_spark")
    ap.add_argument("--repo-root", required=True)
    ap.add_argument("--overwrite", action="store_true")
    a = ap.parse_args()
    sys.path.insert(0, a.repo_root)
    os.environ.update(RELATE_TELEMETRY="off", GRAPHBENCH_VOLUME=a.volume, GRAPHBENCH_DATASET_ROOT=a.dataset_root,
                      GRAPHBENCH_DATA_DIR="/tmp/graphbench_ref/data")

    from graphbench import datasets
    from graphbench.analysis import run as analysis_run
    from graphbench.analysis import verify
    from graphbench.warehouse import workspace_client

    w = workspace_client()
    for ds in [d for d in a.datasets.split(",") if d]:
        target = f"{datasets.volume_dataset_dir(ds)}/{verify.EXPECTED_FILENAME}"
        if not a.overwrite:
            try:
                w.files.get_metadata(target)
                print(f"REFERENCE_EXISTS {ds}", flush=True)
                continue
            except Exception:
                pass
        t0 = time.time()
        # the child process cannot use the job's runtime credential, so it gets local copies from the volume mount
        local_dir = datasets.dataset_dir(ds)
        local_dir.mkdir(parents=True, exist_ok=True)
        for name in ("nodes.parquet", "edges.parquet", "manifest.json"):
            shutil.copy(f"{datasets.volume_dataset_dir(ds)}/{name}", local_dir / name)
        out = f"/tmp/graphbench_ref/{ds}.jsonl"
        analysis_run.main(["--engines", "networkx_analysis_local", "--datasets", ds, "--runs", "1",
                           "--build-reference", "--no-respect-ceilings", "--out", out])
        local = datasets.dataset_dir(ds) / verify.EXPECTED_FILENAME
        rows = [json.loads(x) for x in open(out)] if os.path.exists(out) else []
        bad = [r for r in rows if r.get("status") != "ok"]
        if not local.exists() or bad:
            print(f"REFERENCE_FAILED {ds}: " + json.dumps([(r.get('phase'), r.get('query_id'), r.get('status'),
                                                              str(r.get('error'))[:200]) for r in bad]), flush=True)
            shutil.rmtree(datasets.dataset_dir(ds), ignore_errors=True)
            continue
        w.files.upload(target, io.BytesIO(local.read_bytes()), overwrite=True)
        peak = max((r.get("peak_rss_mb") or 0) for r in rows)
        print(f"REFERENCE_WRITTEN {ds}: {len(rows) - 1} algorithms in {time.time() - t0:.0f} s, peak {peak:.0f} MB",
              flush=True)
        shutil.rmtree(datasets.dataset_dir(ds), ignore_errors=True)


if __name__ == "__main__":
    main()
