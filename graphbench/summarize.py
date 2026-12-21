"""Aggregate results rows into one record per (engine and where it ran, dataset, query or algorithm).

Used by make_charts.py and the README, and meant as the reference reader for the future showcase app: it shows
how to go from raw rows to "cold time, warm median, status, correctness". Tables and charts use each row's
reported_status when present (see docs/details.md, "Reported status"), and the raw status otherwise.

    python -m graphbench.summarize [results/runs/*.jsonl]
"""
from __future__ import annotations

import glob
import statistics
import sys
from collections import defaultdict
from pathlib import Path

from . import results, spec

ROOT = Path(__file__).resolve().parent.parent
DATASET_ORDER = ["poc", "s100k", "s400k", "s1m", "s1500k", "s2m", "s3m", "s4m", "s5m", "s7m", "s10m", "s15m", "s20m",
                 "s25m", "s30m"]
SIZE_ORDER = ["MEDIUM", "LARGE", "XLARGE"]
WAREHOUSE_ORDER = ["Small", "Medium", "Large"]
CLUSTER_ORDER = ["2w", "4w", "8w"]
ENGINE_ORDER = ["relate_databricks_app", "networkx_databricks_app", "gsql2rsql_warehouse", "prograph_warehouse",
                "ontop_warehouse", "networkx_analysis_databricks_app", "nodeweave_serverless",
                "graphframes_classic", "relate_local", "networkx_local"]
APP_ENGINES = ("relate_databricks_app", "networkx_databricks_app", "networkx_analysis_databricks_app")
FAILURES = ("oom", "timeout", "error", "translate_error", "unsupported")
NOT_RUN = ("not_run_oom", "skipped")


def load_all(pattern: str | None = None) -> list[dict]:
    files = sorted(glob.glob(pattern or str(ROOT / "results" / "runs" / "*.jsonl")))
    rows = []
    for f in files:
        rows.extend(results.read(Path(f)))
    return rows


def status_of(row: dict) -> str:
    return row.get("reported_status") or row["status"]


def label(row: dict) -> str:
    """Engine plus where it ran: app compute size for in-app engines, warehouse size for warehouse engines run
    from a Databricks job, client location otherwise."""
    e = row["engine"]
    comp, cl = row.get("compute") or {}, row.get("client") or {}
    if comp.get("location") == "sql_warehouse":
        if cl.get("location") == "databricks_job":
            return f"{e} ({comp.get('warehouse_size')})"
        if cl.get("location") == "databricks_app":
            return f"{e} (from app, {cl.get('app_compute_size')})"
        return f"{e} (from {cl.get('location', '?')})"
    if comp.get("location") == "databricks_app":
        return f"{e} ({comp.get('app_compute_size')})"
    if comp.get("location") == "classic_spark_job":
        return f"{e} ({comp.get('cluster_size')})"
    return e


def label_key(lb: str):
    base = lb.split()[0]
    tail = lb.split()[-1].strip("()")
    size = (SIZE_ORDER.index(tail) if tail in SIZE_ORDER
            else WAREHOUSE_ORDER.index(tail) if tail in WAREHOUSE_ORDER
            else CLUSTER_ORDER.index(tail) if tail in CLUSTER_ORDER
            else -1)
    return (ENGINE_ORDER.index(base) if base in ENGINE_ORDER else 99, "laptop" in lb, size, lb)


def _row_key(r: dict) -> str:
    return r["query_id"] or ("_reload" if r["phase"] == "reload" else "_setup")


def _med(xs):
    xs = [x for x in xs if x is not None]
    return round(statistics.median(xs), 2) if xs else None


def summarize(rows: list[dict]) -> dict:
    """{(label, dataset, query_id or '_setup' or '_reload'): record}. The latest run_id wins per key."""
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for r in rows:
        groups[(label(r), r["dataset"], _row_key(r))].append(r)
    out = {}
    for key, rs in groups.items():
        latest = max(r["run_id"] for r in rs)
        rs = [r for r in rs if r["run_id"] == latest]
        ok = [r for r in rs if status_of(r) == "ok"]
        rec = {"engine": rs[0]["engine"], "label": key[0], "dataset": key[1], "query_id": key[2],
               "engine_version": rs[0]["engine_version"], "scale": rs[0]["scale"], "compute": rs[0]["compute"],
               "client": rs[0]["client"], "run_id": latest, "track": rs[0].get("track", "query")}
        if key[2] in ("_setup", "_reload"):
            r = rs[0]
            rec.update(status=status_of(r), raw_status=r["status"], reason=r.get("reported_reason"),
                       error=r["error"], load_ms=r["engine_ms"], setup_ms=r["e2e_ms"],
                       peak_rss_mb=r["peak_rss_mb"], metrics=r["metrics"])
        elif ok:
            cold = [r for r in ok if r["run_kind"] == "cold"]
            warm = [r for r in ok if r["run_kind"] == "warm"]
            flags = {r["correctness_flag"] for r in ok}
            flag = ("silent_wrong_answer" if "silent_wrong_answer" in flags
                    else "disagrees_with_prograph" if "disagrees_with_prograph" in flags
                    else next(iter(flags)) if flags in ({"correct"}, {"agrees_with_prograph"}) else "unverified")
            bases = {r.get("correctness_basis") for r in ok}
            failed_later = [r for r in rs if status_of(r) != "ok"]
            rec.update(status="ok", correctness_flag=flag,
                       correctness_basis=next(iter(bases)) if len(bases) == 1 else "mixed",
                       rows=ok[-1]["rows"], result_hash=ok[-1].get("result_hash"),
                       expected_rows=(ok[-1].get("correctness_detail") or {}).get("expected_rows"),
                       cold_e2e_ms=cold[0]["e2e_ms"] if cold else None,
                       cold_engine_ms=cold[0]["engine_ms"] if cold else None,
                       warm_e2e_ms=_med([r["e2e_ms"] for r in warm]),
                       warm_engine_ms=_med([r["engine_ms"] for r in warm]),
                       warm_runs=len(warm), peak_rss_mb=max((r["peak_rss_mb"] or 0) for r in ok) or None,
                       known_issue=ok[0].get("known_issue"),
                       later_failure=status_of(failed_later[0]) if failed_later else None,
                       sql_chars=(ok[0].get("metrics") or {}).get("sql_chars"),
                       summary=(ok[-1].get("metrics") or {}).get("summary"))
        else:
            r = rs[0]
            rec.update(status=status_of(r), raw_status=r["status"], reason=r.get("reported_reason"),
                       error=r["error"], correctness_flag=None, known_issue=r.get("known_issue"),
                       peak_rss_mb=r.get("peak_rss_mb"), cold_e2e_ms=r.get("e2e_ms"))
        out[key] = rec
    return out


def fmt_ms(v) -> str:
    if v is None:
        return "–"
    if v < 10:
        return f"{v:.1f}"
    if v < 10_000:
        return f"{v:,.0f}"
    return f"{v / 1000:,.1f} s"


def status_text(rec: dict) -> str:
    st = rec["status"]
    if st == "oom":
        return "OOM (inferred)" if (rec.get("reason") or "").startswith("inferred") else "OOM"
    return {"translate_error": "translate error", "unsupported": "unsupported", "timeout": "timeout",
            "error": "error", "harness_limited": "not conclusive", "not_run_oom": "not run (OOM)",
            "skipped": "not run (OOM)"}.get(st, st)


BASIS_MARK = {"networkx_reference": "", "expected_answers": "", "expected_sparql": "",
              "spark_sql_crosscheck": " (Spark SQL check)",
              "prograph_cross_check": " (checked against prograph)"}


def cell(rec: dict | None) -> str:
    if rec is None:
        return "–"
    if rec["status"] != "ok":
        return status_text(rec)
    s = fmt_ms(rec["warm_e2e_ms"] if rec["warm_e2e_ms"] is not None else rec["cold_e2e_ms"])
    flag = rec["correctness_flag"]
    if flag == "silent_wrong_answer":
        s += f" **wrong ({rec['rows']} of {rec['expected_rows']} rows)**" if rec.get("expected_rows") else " **wrong**"
    elif flag == "agrees_with_prograph":
        s += " (checked against prograph)"
    elif flag == "disagrees_with_prograph":
        s += f" **disagrees with prograph ({rec['rows']} vs {rec['expected_rows']} rows)**"
    elif flag == "unverified":
        s += " (unverified)"
    else:
        s += BASIS_MARK.get(rec.get("correctness_basis"), "")
    return s


def _ids(track: str) -> list[str]:
    if track == "analysis":
        from .analysis import spec as analysis_spec

        return analysis_spec.algorithm_ids()
    return spec.query_ids()


def markdown_table(summary: dict, dataset: str, labels: list[str], track: str = "query") -> str:
    ids = _ids(track)
    head = f"| {'Algorithm' if track == 'analysis' else 'Query'} | " + " | ".join(labels) + " |\n|---|" \
        + "---|" * len(labels) + "\n"
    lines = []
    for q in ids:
        cells = []
        for lb in labels:
            rec = summary.get((lb, dataset, q))
            setup = summary.get((lb, dataset, "_setup"))
            if rec is None and setup and setup["status"] != "ok":
                rec = setup
            cells.append(cell(rec))
        lines.append(f"| `{q}` | " + " | ".join(cells) + " |")
    return head + "\n".join(lines)


def _peak(summary: dict, lb: str, d: str) -> float | None:
    return max([summary[k].get("peak_rss_mb") or 0 for k in summary if k[0] == lb and k[1] == d] or [0]) or None


def _nodes(summary: dict, d: str | None) -> int | None:
    if not d:
        return None
    scales = [r["scale"] for k, r in summary.items() if k[1] == d and r.get("scale") and r["scale"].get("nodes")]
    sc = next((x for x in scales if not x.get("approx")), scales[0] if scales else {})
    return sc.get("nodes")


def ds_name(summary: dict, d: str | None) -> str:
    n = _nodes(summary, d)
    if not d:
        return "none"
    return f"{n / 1e6:.1f}M" if n and n >= 1e6 else f"{n / 1e3:.0f}k" if n else d


def setup_table(summary: dict, labels: list[str]) -> str:
    """Load time, reload and peak memory per (engine, dataset) for in-process engines."""
    head = ("| Engine | Dataset | Setup | Download (ms) | Open / load (ms) | Reload | Reload (ms) | Peak RSS (MB) "
            "| Memory limit (MB) |\n|---|---|---|---|---|---|---|---|---|\n")
    lines = []
    for lb in labels:
        for d in DATASET_ORDER:
            rec = summary.get((lb, d, "_setup"))
            if not rec or (rec["compute"] or {}).get("location") == "sql_warehouse" or rec["status"] in NOT_RUN:
                continue
            rl = summary.get((lb, d, "_reload"))
            peak = _peak(summary, lb, d)
            m = rec.get("metrics") or {}
            limit = (rec["compute"] or {}).get("memory_limit_mb")
            no_reload = rec.get("track") == "analysis"
            lines.append(f"| {lb} | {d} | {status_text(rec) if rec['status'] != 'ok' else 'ok'} | "
                         f"{fmt_ms(m.get('download_ms') or None)} | "
                         f"{fmt_ms(rec.get('load_ms')) if rec['status'] == 'ok' else '–'} | "
                         f"{'–' if no_reload else (status_text(rl) if rl['status'] != 'ok' else 'ok') if rl else 'not run'} | "
                         f"{fmt_ms(rl.get('load_ms')) if rl and rl['status'] == 'ok' else '–'} | "
                         f"{f'{peak:,.0f}' if peak else '–'} | {f'{limit:,.0f}' if limit else '–'} |")
    return head + "\n".join(lines)


def _cell_statuses(summary: dict, lb: str, d: str, with_reload: bool = False) -> list[dict]:
    keys = [k for k in summary if k[0] == lb and k[1] == d and (with_reload or k[2] != "_reload")]
    return [summary[k] for k in keys]


def ceilings(summary: dict) -> list[dict]:
    """Per (in-app engine and track, app size): the largest size where every setup and query row is ok, the first
    size with a failure (oom, timeout, error), the sizes that are only harness-limited (not conclusive), the reload
    ceiling, and the first size not run."""
    out = []
    for eng in APP_ENGINES:
        for size in SIZE_ORDER:
            lb = f"{eng} ({size})"
            tried = [d for d in DATASET_ORDER if (lb, d, "_setup") in summary
                     and summary[(lb, d, "_setup")]["status"] not in NOT_RUN]
            if not tried:
                continue
            not_run = [d for d in DATASET_ORDER if (lb, d, "_setup") in summary
                       and summary[(lb, d, "_setup")]["status"] in NOT_RUN]
            comp = summary[(lb, tried[0], "_setup")]["compute"] or {}
            fully_ok, failed, inconclusive = [], [], []
            for d in tried:
                sts = [r["status"] for r in _cell_statuses(summary, lb, d)]
                if all(s == "ok" for s in sts):
                    fully_ok.append(d)
                elif any(s in FAILURES for s in sts):
                    failed.append(d)
                elif "harness_limited" in sts:
                    inconclusive.append(d)
            first_fail = failed[0] if failed else None
            how = None
            if first_fail:
                recs = [r for r in _cell_statuses(summary, lb, first_fail) if r["status"] in FAILURES]
                setup = summary[(lb, first_fail, "_setup")]
                r = setup if setup["status"] in FAILURES else recs[0]
                where = "setup" if r is setup else ", ".join(sorted({x["query_id"] for x in recs}))
                how = (where, status_text(r))
            reload_ok = [d for d in tried if (summary.get((lb, d, "_reload")) or {}).get("status") == "ok"]
            reload_fail = next((d for d in tried if (lb, d, "_reload") in summary
                                and summary[(lb, d, "_reload")]["status"] in FAILURES), None)
            last = fully_ok[-1] if fully_ok else None
            out.append({
                "size": size, "engine": eng, "track": "analysis" if "analysis" in eng else "query",
                "memory_limit_mb": comp.get("memory_limit_mb"), "cpu_count": comp.get("cpu_count"),
                "cpu_quota": comp.get("cpu_quota"), "largest_fully_ok": last,
                "peak_rss_mb": _peak(summary, lb, last) if last else None,
                "first_failure": first_fail, "failure": how, "not_conclusive": inconclusive,
                "reload_last_ok": reload_ok[-1] if reload_ok else None, "reload_first_failure": reload_fail,
                "first_not_run": not_run[0] if not_run else None, "largest_tried": tried[-1],
            })
    return out


SHORT_ENGINE = {"relate_databricks_app": "Relate", "networkx_databricks_app": "NetworkX",
                "networkx_analysis_databricks_app": "NetworkX", "gsql2rsql_warehouse": "gsql2rsql",
                "prograph_warehouse": "prograph", "nodeweave_serverless": "nodeweave",
                "graphframes_classic": "GraphFrames"}


def spark_ceilings(summary: dict) -> list[dict]:
    """Per classic Spark cluster size: largest size where setup and all supported algorithms are ok,
    first hard failure (oom, timeout, error), and first size not run."""
    hard_failures = ("oom", "timeout", "error")
    out = []
    for sz in CLUSTER_ORDER:
        lb = f"graphframes_classic ({sz})"
        tried = [d for d in DATASET_ORDER if (lb, d, "_setup") in summary
                 and summary[(lb, d, "_setup")]["status"] not in NOT_RUN]
        if not tried:
            continue
        not_run = [d for d in DATASET_ORDER if (lb, d, "_setup") in summary
                   and summary[(lb, d, "_setup")]["status"] in NOT_RUN]
        comp = summary[(lb, tried[0], "_setup")]["compute"] or {}
        fully_ok, failed = [], []
        for d in tried:
            recs = _cell_statuses(summary, lb, d)
            non_unsup = [r for r in recs if r["status"] != "unsupported"]
            if non_unsup and all(r["status"] == "ok" for r in non_unsup):
                fully_ok.append(d)
            elif any(r["status"] in hard_failures for r in recs):
                failed.append(d)
        first_fail = failed[0] if failed else None
        how = None
        if first_fail:
            recs = [r for r in _cell_statuses(summary, lb, first_fail) if r["status"] in hard_failures]
            setup = summary[(lb, first_fail, "_setup")]
            r = setup if setup["status"] in hard_failures else recs[0]
            where = "setup" if r is setup else ", ".join(sorted({x["query_id"] for x in recs}))
            how = (where, status_text(r))
        out.append({
            "size": sz,
            "engine": "graphframes_classic",
            "node_type_id": comp.get("node_type_id", "r6i.xlarge"),
            "num_workers": comp.get("num_workers"),
            "worker_cores": comp.get("worker_cores"),
            "worker_memory_mb": comp.get("worker_memory_mb"),
            "largest_fully_ok": fully_ok[-1] if fully_ok else None,
            "first_failure": first_fail,
            "failure": how,
            "first_not_run": not_run[0] if not_run else None,
            "largest_tried": tried[-1],
        })
    return out


def spark_ceiling_table(summary: dict) -> str:
    cs = spark_ceilings(summary)
    if not cs:
        return ""
    head = ("| Engine, track | Cluster size | Largest fully ok (5 supported algos) | First failure (how) | Not run from |\n"
            "|---|---|---|---|---|\n")
    lines = []
    for c in cs:
        mem_gb = f"{c['worker_memory_mb'] / 1024:.0f} GB" if c.get("worker_memory_mb") else "?"
        spec_desc = f"{c['size']} ({c['num_workers']} x {c['node_type_id']}, {c['worker_cores']} vCPU / {mem_gb} workers)"
        fail = (f"{ds_name(summary, c['first_failure'])}, {c['failure'][0]}: {c['failure'][1]}"
                if c["first_failure"] else f"none up to {ds_name(summary, c['largest_tried'])}")
        nr = c["first_not_run"]
        lines.append(f"| GraphFrames, analysis | {spec_desc} | {ds_name(summary, c['largest_fully_ok'])} | "
                     f"{fail} | {ds_name(summary, nr) if nr else '–'} |")
    return head + "\n".join(lines)


def ceiling_table(summary: dict) -> str:
    head = ("| Engine, track | App size (memory limit) | Largest fully ok | First failure (how) | Not conclusive "
            "(harness limited) | Reload: last ok / first failure | Not run from |\n|---|---|---|---|---|---|---|\n")
    lines = []
    for c in ceilings(summary):
        lim = f"{c['size']} ({c['memory_limit_mb'] / 1024:.0f} GB)" if c["memory_limit_mb"] else c["size"]
        fail = f"{ds_name(summary, c['first_failure'])}, {c['failure'][0]}: {c['failure'][1]}" if c["first_failure"] else \
            f"none up to {ds_name(summary, c['largest_tried'])}"
        inc = ", ".join(ds_name(summary, d) for d in c["not_conclusive"]) or "–"
        rel = "–" if c["track"] == "analysis" else \
            f"{ds_name(summary, c['reload_last_ok'])} / {ds_name(summary, c['reload_first_failure']) if c['reload_first_failure'] else 'none'}"
        nr = c["first_not_run"]
        lines.append(f"| {SHORT_ENGINE[c['engine']]}, {c['track']} | {lim} | {ds_name(summary, c['largest_fully_ok'])} | "
                     f"{fail} | {inc} | {rel} | {ds_name(summary, nr) if nr else '–'} |")
    return head + "\n".join(lines)


def translator_labels(summary: dict) -> list[str]:
    return sorted({k[0] for k in summary if k[0].split()[0] in ("gsql2rsql_warehouse", "prograph_warehouse")
                   and k[0].split()[-1].strip("()") in WAREHOUSE_ORDER}, key=label_key)


def translator_table(summary: dict, engine: str) -> str:
    """Warm e2e per query and dataset for one warehouse engine (rows: dataset and warehouse size)."""
    qids = spec.query_ids()
    head = "| Dataset | Warehouse | " + " | ".join(f"`{q.split('_', 1)[0]}`" for q in qids) + " |\n|---|---|" \
        + "---|" * len(qids) + "\n"
    eng_labels = sorted(
        {k[0] for k in summary if k[0].startswith(engine + " ") and k[0].split()[-1].strip("()") in WAREHOUSE_ORDER},
        key=label_key,
    )
    lines = []
    for d in DATASET_ORDER:
        for lb in eng_labels:
            if (lb, d, "_setup") not in summary:
                continue
            cells = [cell(summary.get((lb, d, q))) for q in qids]
            lines.append(f"| {ds_name(summary, d)} | {lb.split()[-1].strip('()')} | " + " | ".join(cells) + " |")
    return head + "\n".join(lines)


def sparql_agreement(summary: dict, warehouse: str = "Small") -> dict:
    """{dataset: (matched_queries, compared_queries)} comparing unverified SPARQL rows against prograph/gsql2rsql."""
    out = {}
    sp = f"ontop_warehouse ({warehouse})"
    pg = f"prograph_warehouse ({warehouse})"
    gs = f"gsql2rsql_warehouse ({warehouse})"
    for d in DATASET_ORDER:
        same, n = [], 0
        for q in spec.query_ids():
            rs = summary.get((sp, d, q))
            if not (rs and rs["status"] == "ok" and rs.get("correctness_flag") == "unverified"):
                continue
            rp, rg = summary.get((pg, d, q)), summary.get((gs, d, q))
            refs = [r for r in (rp, rg) if r and r["status"] == "ok" and r.get("result_hash")]
            if not refs:
                continue
            n += 1
            if any(rs["result_hash"] == r["result_hash"] for r in refs):
                same.append(q)
        if n:
            out[d] = (same, n)
    return out


def translator_agreement(summary: dict, warehouse: str = "Small") -> dict:
    """{dataset: (queries where gsql2rsql and prograph return the same answer hash, queries compared)} for sizes
    without reference answers."""
    out = {}
    for d in DATASET_ORDER:
        a, b = f"gsql2rsql_warehouse ({warehouse})", f"prograph_warehouse ({warehouse})"
        same, n = [], 0
        for q in spec.query_ids():
            ra, rb = summary.get((a, d, q)), summary.get((b, d, q))
            if not (ra and rb and ra["status"] == "ok" and rb["status"] == "ok"):
                continue
            if ra["correctness_flag"] != "unverified" and rb["correctness_flag"] != "unverified":
                continue
            n += 1
            if ra["result_hash"] == rb["result_hash"]:
                same.append(q)
        if n:
            out[d] = (same, n)
    return out


def app_labels_for(summary: dict, dataset: str, track: str = "query") -> list[str]:
    if track == "sparql":
        return sorted({k[0] for k in summary if summary[k].get("track") == "sparql"
                       and k[1] == dataset and k[2] == "_setup"}, key=label_key)
    engines = ("networkx_analysis_databricks_app",) if track == "analysis" else \
        ("relate_databricks_app", "networkx_databricks_app")
    labels = [f"{e} ({s})" for e in engines for s in SIZE_ORDER if (f"{e} ({s})", dataset, "_setup") in summary]
    if track == "analysis":
        if ("nodeweave_serverless", dataset, "_setup") in summary:
            labels.append("nodeweave_serverless")
        for sz in CLUSTER_ORDER:
            if (f"graphframes_classic ({sz})", dataset, "_setup") in summary:
                labels.append(f"graphframes_classic ({sz})")
    if track == "query":
        labels += [lb for lb in translator_labels(summary) if (lb, dataset, "_setup") in summary]
    return labels


def _pick_analysis_rec(summary: dict, engine: str, dataset: str, algo: str) -> dict | None:
    if engine == "graphframes_classic":
        for sz in reversed(CLUSTER_ORDER):
            r = summary.get((f"graphframes_classic ({sz})", dataset, algo))
            if r and r["status"] == "ok" and r.get("summary"):
                return r
        return None
    return summary.get((engine, dataset, algo))


def analysis_agreement(summary: dict, engine: str = "nodeweave_serverless",
                       ref_engine: str = "networkx") -> dict:
    """{(dataset, algorithm): (agrees, detail)}: an analysis engine's summary compared against NetworkX from
    the apps (largest app size with an ok row) or against nodeweave_serverless, using analysis_spec rules."""
    from .analysis import spec as analysis_spec
    from .analysis import verify

    out = {}
    for d in DATASET_ORDER:
        for a in analysis_spec.algorithm_ids():
            rec = _pick_analysis_rec(summary, engine, d, a)
            if ref_engine == "networkx":
                refs = [summary.get((f"networkx_analysis_databricks_app ({s})", d, a)) for s in reversed(SIZE_ORDER)]
                ref = next((r for r in refs if r and r["status"] == "ok" and r.get("summary")), None)
            else:
                ref = _pick_analysis_rec(summary, ref_engine, d, a)
            if rec and rec["status"] == "ok" and rec.get("summary") and ref:
                ok, _, detail = verify.compare_summary(a, rec["summary"], {"summary": ref["summary"]})
                out[(d, a)] = (ok, detail)
    return out


def agreement_table(summary: dict, engine: str = "nodeweave_serverless",
                    ref_engine: str = "networkx") -> str:
    agr = analysis_agreement(summary, engine, ref_engine=ref_engine)
    from .analysis import spec as analysis_spec

    ids = analysis_spec.algorithm_ids()
    ds = [d for d in DATASET_ORDER if any((d, a) in agr for a in ids)]
    head = "| Algorithm | " + " | ".join(ds_name(summary, d) for d in ds) + " |\n|---|" + "---|" * len(ds) + "\n"
    lines = []
    for a in ids:
        cells = []
        for d in ds:
            if (d, a) not in agr:
                cells.append("–")
                continue
            ok, det = agr[(d, a)]
            note = ""
            if a == "louvain":
                note = f" (Q {det['got_modularity']:.3f} vs {det['expected_modularity']:.3f})"
            elif a == "pagerank":
                note = f" (top-20 overlap {det['top_k_overlap']:.2f}, rank corr. {det['shared_top_k_spearman']:.3f})"
            cells.append(("agree" if ok else "**differ**") + note)
        lines.append(f"| `{a}` | " + " | ".join(cells) + " |")
    return head + "\n".join(lines)


def basis_counts(summary: dict, rows: list[dict]) -> dict:
    """{(dataset, correctness_basis): count} over ok analysis rows."""
    c: dict = defaultdict(int)
    for r in rows:
        if r.get("track") == "analysis" and status_of(r) == "ok" and r["phase"] == "query":
            c[(r["dataset"], r.get("correctness_basis"))] += 1
    return dict(c)


def main(argv=None):
    argv = argv if argv is not None else sys.argv[1:]
    rows = []
    for f in argv or [str(ROOT / "results" / "runs" / "*.jsonl")]:
        rows.extend(load_all(f))
    summary = summarize(rows)
    print("# Benchmark summary\n\nGenerated by `python -m graphbench.summarize` from results/runs/*.jsonl. Warm median "
          "end-to-end time, ms unless marked s; reported status (see docs/details.md). nodeweave and GraphFrames: "
          "one cold run per algorithm.\n")
    print("## Ceiling by app size (reported status)\n")
    print(ceiling_table(summary))
    gf_ceiling = spark_ceiling_table(summary)
    if gf_ceiling:
        print("\n## Ceiling by classic Spark cluster size (GraphFrames)\n")
        print(gf_ceiling)
    print("\n## Query track\n")
    for d in DATASET_ORDER:
        labels = app_labels_for(summary, d)
        if labels:
            print(f"\n### {d} ({ds_name(summary, d)} nodes)\n")
            print(markdown_table(summary, d, labels))
    for e in ("gsql2rsql_warehouse", "prograph_warehouse"):
        print(f"\n### {e} by size\n")
        print(translator_table(summary, e))
    print("\n### gsql2rsql vs prograph answer agreement where no reference exists (Small warehouse)\n")
    for d, (same, n) in translator_agreement(summary).items():
        print(f"- {d}: {len(same)} of {n} unverified queries agree ({', '.join(q.split('_', 1)[0] for q in same)})")
    print("\n## Analysis track\n")
    for d in DATASET_ORDER:
        labels = app_labels_for(summary, d, "analysis")
        if labels:
            print(f"\n### {d} ({ds_name(summary, d)} nodes)\n")
            print(markdown_table(summary, d, labels, "analysis"))
    print("\n### nodeweave vs NetworkX: do the two analysis engines agree?\n")
    print("Each nodeweave summary compared with NetworkX's from the apps (largest app size with an ok row), using "
          "the correctness rules of benchmarks/analysis_spec.yaml with NetworkX as the reference.\n")
    print(agreement_table(summary))
    if any(k[0].startswith("graphframes_classic ") for k in summary):
        print("\n### graphframes_classic vs NetworkX: do they agree?\n")
        print("Largest GraphFrames cluster size with an ok row at each dataset compared with NetworkX's from the apps.\n")
        print(agreement_table(summary, "graphframes_classic", ref_engine="networkx"))
        print("\n### graphframes_classic vs nodeweave: do the two Spark engines agree?\n")
        print("Largest GraphFrames cluster size with an ok row at each dataset compared with nodeweave on serverless Spark.\n")
        print(agreement_table(summary, "graphframes_classic", ref_engine="nodeweave_serverless"))
    if any(r.get("track") == "sparql" for r in summary.values()):
        print("\n## SPARQL track\n")
        print("| Query | Language expressibility | Question |\n|---|---|---|")
        for q in spec.load()["queries"]:
            expr = q.get("language_expressibility", "exact")
            question = " ".join(str(q.get("question", q.get("title", ""))).split())
            print(f"| `{q['id']}` | `{expr}` | {question} |")
        print("\n### ontop_warehouse by size\n")
        print(translator_table(summary, "ontop_warehouse"))
        agr = sparql_agreement(summary)
        if agr:
            print("\n### ontop_warehouse vs Cypher translators where no SPARQL reference exists (Small warehouse)\n")
            for d, (same, n) in agr.items():
                print(f"- {d}: {len(same)} of {n} unverified queries match Cypher answer hash ({', '.join(q.split('_', 1)[0] for q in same)})")
        for d in DATASET_ORDER:
            labels = app_labels_for(summary, d, "sparql")
            if labels:
                print(f"\n### {d} ({ds_name(summary, d)} nodes)\n")
                print(markdown_table(summary, d, labels, "sparql"))
    print("\n## Setup, reload and memory (in-process engines)\n")
    print(setup_table(summary, sorted({k[0] for k in summary if k[0].split()[0] in APP_ENGINES}, key=label_key)))


if __name__ == "__main__":
    main()
