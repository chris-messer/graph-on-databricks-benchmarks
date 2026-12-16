"""Build the reference answer for each (dataset, query): run the reference engine (Relate) and cross-check
it with the second reference engine (NetworkX's hand-written equivalents). Writes data/<dataset>/expected.json.

    python -m graphbench.reference --datasets poc,s100k
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import time

from . import adapters, datasets, normalize, spec

MAX_STORED_SIGNATURES = 50_000


def _run_once(adapter, q, timeout_s):
    def alarm(_s, _f):
        raise TimeoutError(f"no answer within {timeout_s:.0f}s")

    signal.signal(signal.SIGALRM, alarm)
    signal.alarm(int(timeout_s))
    t0 = time.perf_counter()
    try:
        res = adapter.run(q)
        return normalize.signatures(res.rows, q["key"]), None, round((time.perf_counter() - t0) * 1000, 1)
    except Exception as e:
        return None, f"{type(e).__name__}: {e}"[:500], round((time.perf_counter() - t0) * 1000, 1)
    finally:
        signal.alarm(0)


def build(dataset: str, timeout_s: float = 600.0, engines: list[str] | None = None,
          query_ids: list[str] | None = None) -> dict:
    s = spec.load()
    names = engines or s["reference_engines"]
    if query_ids:
        s = dict(s, queries=[q for q in s["queries"] if q["id"] in query_ids])
    out = {"dataset": dataset, "spec_version": s["spec_version"], "reference_engines": names, "queries": {}}
    # One engine in memory at a time, so the reference build for large datasets needs max(), not sum(), of RAM.
    by_engine: dict[str, dict] = {}
    for n in names:
        a = adapters.get(n)
        a.setup(dataset)
        by_engine[n] = {}
        for q in s["queries"]:
            ok, _ = a.supports(q)
            by_engine[n][q["id"]] = _run_once(a, q, timeout_s) if ok else (None, "unsupported", None)
            sigs, err, ms = by_engine[n][q["id"]]
            print(f"[reference {dataset} {q['id']}] {n}: "
                  f"{'rows=' + str(len(sigs)) if sigs is not None else 'FAILED ' + str(err)} ({ms} ms)", flush=True)
        a.teardown()
        del a
    for q in s["queries"]:
        answers = {n: by_engine[n][q["id"]] for n in names}
        ref_name = next((n for n in names if answers[n][0] is not None), None)
        entry = {"engine": ref_name, "rows": None, "hash": None, "signatures": None, "cross_check": {}}
        if ref_name:
            sigs = answers[ref_name][0]
            entry.update(rows=len(sigs), hash=normalize.result_hash(sigs),
                         signatures=[list(t) for t in sigs] if len(sigs) <= MAX_STORED_SIGNATURES else None)
        for n in names:
            if n == ref_name:
                continue
            sigs, err, _ = answers[n]
            if sigs is None or ref_name is None:
                entry["cross_check"][n] = {"status": "unavailable", "error": err}
                continue
            agree, detail = normalize.compare(sigs, entry)
            entry["cross_check"][n] = {"status": "agree" if agree else "disagree", "rows": len(sigs),
                                       **({} if agree else detail)}
        entry["errors"] = {n: answers[n][1] for n in names if answers[n][1]}
        out["queries"][q["id"]] = entry
    path = datasets.dataset_dir(dataset) / "expected.json"
    path.write_text(json.dumps(out))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--datasets", required=True)
    ap.add_argument("--timeout-s", type=float, default=600.0)
    a = ap.parse_args()
    os.environ["GRAPHBENCH_TIMEOUT_S"] = str(a.timeout_s)
    for d in a.datasets.split(","):
        out = build(d, a.timeout_s)
        summary = {qid: {"rows": e["rows"], "engine": e["engine"],
                         "cross_check": {k: v["status"] for k, v in e["cross_check"].items()}}
                   for qid, e in out["queries"].items()}
        print(json.dumps({d: summary}, indent=1))


if __name__ == "__main__":
    main()
