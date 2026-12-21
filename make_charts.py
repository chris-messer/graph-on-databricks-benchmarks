#!/usr/bin/env python
"""Regenerate every README chart from the JSONL results. No numbers are hard-coded here.

Usage: python make_charts.py

- Laptop baseline (NetworkX vs Relate, original repo): results/laptop_baseline/*.jsonl -> images/laptop_baseline/
- Engine comparison (benchmark spec, all engines):     results/runs/*.jsonl            -> images/
"""
import json
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import Patch  # noqa: E402

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
RESULTS = ROOT / "results"
IMAGES = ROOT / "images"
SWEEP = "results/laptop_baseline/sweep-relate-1.5.0.jsonl"
EXTRA = "results/laptop_baseline/extra-items-1-4-relate-1.5.0.jsonl"
BASELINE_IMAGES = IMAGES / "laptop_baseline"
VERSION = "relate-db 1.5.0, networkx 3.3"

RELATE = "#1f5fa8"
NX = "#d9822b"
NX_LIGHT = "#f0c28f"
GREY = "#8a8a8a"
DPI = 150

plt.rcParams.update({
    "font.size": 11,
    "axes.titlesize": 12,
    "axes.labelsize": 11,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.grid": True,
    "axes.axisbelow": True,
    "grid.color": "#e3e3e3",
    "grid.linewidth": 0.8,
    "legend.frameon": False,
    "figure.facecolor": "white",
})


def load(name):
    with open(ROOT / name) as f:
        return [json.loads(line) for line in f if line.strip()]


sweep = load(SWEEP)
extra = load(EXTRA)


def pick(rows, **kw):
    hits = [r for r in rows if all(r.get(k) == v for k, v in kw.items())]
    if len(hits) != 1:
        raise ValueError(f"expected 1 row for {kw}, got {len(hits)}")
    return hits[0]


def size_label(m):
    n = m // 4
    short = {10_000: "10k", 100_000: "100k", 1_000_000: "1M"}[n]
    edges = {40_000: "40k", 400_000: "400k", 4_000_000: "4M"}[m]
    return f"{short} nodes / {edges} edges"


def fmt_s(v, decimals=None):
    """Label format matching the README tables."""
    if decimals is not None:
        return f"{v:.{decimals}f}"
    if v < 0.1:
        return f"{v:.3f}"
    if v < 10:
        return f"{v:.2f}"
    return f"{v:.1f}"


def caption(fig, text):
    fig.text(0.01, 0.01, text, fontsize=8.5, color="#555555", ha="left", va="bottom")


def save(fig, name, folder=None):
    folder = folder or BASELINE_IMAGES
    folder.mkdir(parents=True, exist_ok=True)
    fig.savefig(folder / name, dpi=DPI, bbox_inches="tight", facecolor="white",
                metadata={"Software": None})
    plt.close(fig)
    print("wrote", (folder / name).relative_to(ROOT))


def bar_labels(ax, bars, labels, pad=3):
    for b, lab in zip(bars, labels):
        ax.annotate(lab, (b.get_x() + b.get_width() / 2, b.get_height()),
                    xytext=(0, pad), textcoords="offset points",
                    ha="center", va="bottom", fontsize=9)


# ---------------------------------------------------------------- a. basic operations by graph size
def chart_sweep():
    sizes = [(10_000, 40_000), (100_000, 400_000), (1_000_000, 4_000_000)]
    rel = [pick(sweep, backend="relate", n=n, m=m) for n, m in sizes]
    nxr = [pick(sweep, backend="networkx", n=n, m=m) for n, m in sizes]
    xt = [size_label(m).replace(" nodes / ", " nodes\n") for _, m in sizes]
    fig, axes = plt.subplots(1, 2, figsize=(10, 4.8))
    for ax, key, title in [
        (axes[0], "build_total_s", "Build time"),
        (axes[1], "full_scan_s", "Full edge scan time"),
    ]:
        w = 0.38
        xs = range(len(sizes))
        rv = [r[key] for r in rel]
        nv = [r[key] for r in nxr]
        b1 = ax.bar([x - w / 2 for x in xs], rv, w, color=RELATE, label="Relate 1.5.0")
        b2 = ax.bar([x + w / 2 for x in xs], nv, w, color=NX, label="NetworkX 3.3")
        bar_labels(ax, b1, [fmt_s(v) for v in rv])
        bar_labels(ax, b2, [fmt_s(v) for v in nv])
        ax.set_yscale("log")
        ax.set_ylim(top=max(rv + nv) * 4)
        ax.set_xticks(list(xs))
        ax.set_xticklabels(xt, fontsize=9.5)
        ax.set_ylabel("Seconds (log scale)")
        ax.set_title(title)
    axes[0].legend(loc="upper left")
    fig.suptitle("Build and full edge scan time by graph size (lower is better)",
                 fontsize=13, y=1.0)
    fig.tight_layout(rect=(0, 0.04, 1, 0.98))
    caption(fig, f"Source: {SWEEP}, {VERSION}. Single run per cell. Y-axis is logarithmic.")
    save(fig, "sweep-build-and-scan.png")


# ---------------------------------------------------------------- b. reopen vs rebuild
def chart_reload():
    sizes = [(100_000, 400_000), (1_000_000, 4_000_000)]
    rows = [pick(extra, item="1_reload", n=n, m=m) for n, m in sizes]
    fig, axes = plt.subplots(1, 2, figsize=(9, 4.6))
    for ax, row, (n, m) in zip(axes, rows, sizes):
        vals = [row["relate_reopen_median_s"], row["nx_rebuild_from_parquet_median_s"]]
        bars = ax.bar(["Relate\nreopen store", "NetworkX\nrebuild from Parquet"], vals,
                      color=[RELATE, NX], width=0.55)
        bar_labels(ax, bars, [fmt_s(v, 3) for v in vals])
        ax.set_ylim(0, max(vals) * 1.15)
        ax.set_ylabel("Seconds, median of 3 fresh processes")
        ax.set_title(size_label(m))
    fig.suptitle("Reopening a Relate store vs rebuilding NetworkX from Parquet (lower is better)",
                 fontsize=12.5, y=1.0)
    fig.tight_layout(rect=(0, 0.04, 1, 0.98))
    caption(fig, f"Source: {EXTRA} (reopen vs rebuild test), {VERSION}.")
    save(fig, "reload-vs-rebuild.png")


# ---------------------------------------------------------------- c. build from the same source
def chart_same_source():
    sizes = [(100_000, 400_000), (1_000_000, 4_000_000)]
    rows = [pick(extra, item="2_build_same_source", n=n, m=m) for n, m in sizes]
    fig, axes = plt.subplots(1, 2, figsize=(10, 4.8))
    labels = ["Relate\nUNWIND batches", "Relate\nLOAD CSV", "NetworkX\nfrom Parquet"]
    colors = [RELATE, "#6f9fd6", NX]
    for ax, row, (n, m) in zip(axes, rows, sizes):
        vals = [row["relate_unwind_median_s"], row["relate_load_csv_median_s"],
                row["nx_rebuild_from_parquet_median_s"]]
        dec = 3 if row["runs"] > 1 else 2
        bars = ax.bar(labels, vals, color=colors, width=0.6)
        bar_labels(ax, bars, [fmt_s(v, dec) for v in vals])
        ax.set_ylim(0, max(vals) * 1.15)
        runs = row["runs"]
        note = f"median of {runs}" if runs > 1 else "single run"
        ax.set_ylabel(f"Seconds ({note})")
        ax.set_title(f"{size_label(m)} ({note})")
    fig.suptitle("Building the graph from the same source data (lower is better)",
                 fontsize=13, y=1.0)
    fig.tight_layout(rect=(0, 0.04, 1, 0.98))
    caption(fig, f"Source: {EXTRA} (build from the same source test), {VERSION}. The 1M result is a single run, "
                 "so treat it as indicative.")
    save(fig, "same-source-build.png")


# ---------------------------------------------------------------- d. incremental writes
def chart_incremental():
    batches = [1_000, 10_000, 100_000]
    rows = [pick(extra, item="3_incremental_batch", batch_edges=b) for b in batches]
    single = pick(extra, item="3_single_edge_write")
    fig, (ax, ax2) = plt.subplots(1, 2, figsize=(11, 4.9),
                                  gridspec_kw={"width_ratios": [1.7, 1]})
    w = 0.36
    xs = range(len(batches))
    rv = [r["relate_add_median_s"] for r in rows]
    na = [r["nx_add_median_s"] for r in rows]
    ns = [r["nx_resave_pickle_median_s"] for r in rows]
    tot = [a + s for a, s in zip(na, ns)]
    b1 = ax.bar([x - w / 2 for x in xs], rv, w, color=RELATE, label="Relate add (WAL durable)")
    b2 = ax.bar([x + w / 2 for x in xs], ns, w, color=NX_LIGHT,
                label="NetworkX pickle re-save")
    b3 = ax.bar([x + w / 2 for x in xs], na, w, bottom=ns, color=NX,
                label="NetworkX add (in memory)")
    bar_labels(ax, b1, [fmt_s(v, 4) for v in rv])
    for x, t in zip(xs, tot):
        ax.annotate(f"{t:.2f} total", (x + w / 2, t), xytext=(0, 3),
                    textcoords="offset points", ha="center", va="bottom", fontsize=9)
    ax.set_ylim(0, max(rv + tot) * 1.15)
    ax.set_xticks(list(xs))
    ax.set_xticklabels([f"{b // 1000}k edges" for b in batches])
    ax.set_xlabel("Batch size added to the 100k-node / 400k-edge store")
    ax.set_ylabel("Seconds, median of 3 trials")
    ax.set_title("Durable batch writes")
    ax.legend(loc="upper left")

    vals = [single["relate_autocommit_median_ms"],
            single["nx_add_edge_plus_pickle_resave_median_ms"]]
    bars = ax2.bar(["Relate\nsingle write", "NetworkX add_edge\n+ pickle re-save"], vals,
                   color=[RELATE, NX], width=0.55)
    bar_labels(ax2, bars, [f"{vals[0]:.3f} ms", f"{vals[1]:.1f} ms"])
    ax2.set_yscale("log")
    ax2.set_ylim(0.1, max(vals) * 5)
    ax2.set_ylabel("Milliseconds per edge (log scale)")
    ax2.set_title("Single-edge durable write")
    fig.suptitle("Incremental writes: Relate vs NetworkX add plus re-save (lower is better)",
                 fontsize=13, y=1.0)
    fig.tight_layout(rect=(0, 0.07, 1, 0.98))
    caption(fig, f"Source: {EXTRA} (incremental writes test), {VERSION}. NetworkX bar height is the sum of the "
                 "add median and the pickle re-save median.\nRight panel y-axis is logarithmic; "
                 f"Relate single-edge median over {single['ops_relate']} samples, NetworkX over "
                 f"{single['nx_add_edge_plus_pickle_resave_samples']}.")
    save(fig, "incremental-writes.png")


# ---------------------------------------------------------------- e. per-call cost from a fresh process
def chart_agent():
    r = pick(extra, item="4_agent_per_call")
    items = [
        ("Python interpreter start only (baseline)", r["python_startup_median_ms"], GREY),
        ("Relate CLI, fresh process", r["relate_cli_median_ms"], RELATE),
        ("Relate Python, fresh process\n(includes import relate)",
         r["relate_python_fresh_process_median_ms"], RELATE),
        ("NetworkX from pickle, fresh process\n(includes unpickling)",
         r["networkx_pickle_fresh_process_median_ms"], NX),
    ]
    items = items[::-1]
    fig, ax = plt.subplots(figsize=(9.5, 4.3))
    bars = ax.barh([i[0] for i in items], [i[1] for i in items],
                   color=[i[2] for i in items], height=0.6)
    for b, i in zip(bars, items):
        ax.annotate(f"{i[1]:.0f} ms", (b.get_width(), b.get_y() + b.get_height() / 2),
                    xytext=(4, 0), textcoords="offset points", va="center", fontsize=10)
    ax.set_xlim(0, max(i[1] for i in items) * 1.15)
    ax.grid(axis="y", visible=False)
    ax.set_xlabel(f"Milliseconds per call, median of {r['runs']} wall-clock runs")
    ax.set_title("Cost of one point query from a fresh process (lower is better)")
    ax.legend(handles=[Patch(color=RELATE, label="Relate 1.5.0"),
                       Patch(color=NX, label="NetworkX 3.3"),
                       Patch(color=GREY, label="Baseline")],
              loc="upper right")
    fig.tight_layout(rect=(0, 0.1, 1, 1))
    caption(fig, f"Source: {EXTRA} (per-call cost test), {VERSION}. One-hop count query on the 100k-node store.\n"
                 f"Warm in-process calls ({r['relate_warm_inprocess_mean_ms']:.3f} ms Relate, "
                 f"{r['networkx_warm_inprocess_mean_ms']:.5f} ms NetworkX) are sub-millisecond "
                 "and are in the README table only.")
    save(fig, "agent-per-call.png")

# ================================================================ engine comparison (results/runs/*.jsonl)
BASE_COLORS = {
    "relate_databricks_app": "#1f5fa8", "networkx_databricks_app": "#d9822b",
    "networkx_analysis_databricks_app": "#b5651d",
    "gsql2rsql_warehouse": "#2a9d6f", "prograph_warehouse": "#8a4fbf", "nodeweave_serverless": "#1b7f9e",
    "graphframes_classic": "#c23b22",
}
BASE_SHORT = {
    "relate_databricks_app": "Relate in app", "networkx_databricks_app": "NetworkX in app",
    "networkx_analysis_databricks_app": "NetworkX analysis in app",
    "gsql2rsql_warehouse": "gsql2rsql on warehouse", "prograph_warehouse": "prograph on warehouse",
    "nodeweave_serverless": "nodeweave on serverless Spark",
    "graphframes_classic": "GraphFrames on classic Spark",
}
SIZE_STYLE = {"MEDIUM": ("-", "o", 1.0), "LARGE": ("--", "s", 0.75), "XLARGE": (":", "D", 0.55),
              "Small": ("-", "o", 1.0), "Medium": ("none", "*", 1.0),
              "2w": (":", "^", 0.60), "4w": ("--", "v", 0.80), "8w": ("-", "P", 1.0)}
SOURCE = "Source: results/runs/*.jsonl (exported from Delta by scripts/export_final_results.py)."


def _tail(lb):
    return lb.split()[-1].strip("()")


def color(lb):
    import matplotlib.colors as mc

    base = BASE_COLORS.get(lb.split()[0], GREY)
    k = SIZE_STYLE.get(_tail(lb), (None, None, 1.0))[2]
    return mc.to_hex([1 - k * (1 - c) for c in mc.to_rgb(base)])


def short(lb):
    return f"{BASE_SHORT.get(lb.split()[0], lb.split()[0])} ({_tail(lb)})"


def _engine_data():
    from graphbench import spec, summarize

    rows = summarize.load_all()
    if not rows:
        return None, None, None
    return summarize.summarize(rows), spec.query_ids(), rows


def _series(summary, lb, key, value):
    """[(nodes, value)] over datasets for one label and record key, ok records only."""
    from graphbench import summarize as sm

    pts = []
    for ds in sm.DATASET_ORDER:
        rec = summary.get((lb, ds, key))
        if rec and rec["status"] == "ok" and rec.get("scale", {}).get("nodes"):
            v = value(rec)
            if v is not None:
                pts.append((rec["scale"]["nodes"], v))
    return pts


def _warm(rec):
    return rec["warm_e2e_ms"] if rec["warm_e2e_ms"] is not None else rec["cold_e2e_ms"]


def chart_latency_by_size(summary, qids):
    """Query track: warm end-to-end time per query against graph size, every engine and app/warehouse size."""
    from graphbench import summarize as sm

    labels = sorted({k[0] for k in summary if k[0].split()[0] in BASE_SHORT
                     and "analysis" not in k[0]}, key=sm.label_key)
    fig, axes = plt.subplots(2, 4, figsize=(17, 8.5), sharex=True)
    axes = axes.ravel()
    for ax, q in zip(axes, qids):
        for lb in labels:
            pts = _series(summary, lb, q, _warm)
            if not pts:
                continue
            ls, mk, _ = SIZE_STYLE[_tail(lb)]
            ax.plot(*zip(*pts), color=color(lb), linestyle=ls, marker=mk, markersize=4, linewidth=1.4,
                    label=short(lb))
            wrong = [(n, v) for (n, v), ds in zip(pts, [d for d in sm.DATASET_ORDER
                                                       if (summary.get((lb, d, q)) or {}).get("status") == "ok"])
                     if summary[(lb, ds, q)]["correctness_flag"] == "silent_wrong_answer"]
            if wrong:
                ax.scatter(*zip(*wrong), s=60, facecolor="none", edgecolor="#b00020", linewidth=1.3, zorder=5)
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.set_title(q, fontsize=10.5)
        ax.set_ylabel("ms, warm median (log)")
    ax = axes[-1]
    ax.axis("off")
    handles, names = axes[0].get_legend_handles_labels()
    for a in axes[1:-1]:
        for h, n in zip(*a.get_legend_handles_labels()):
            if n not in names:
                handles.append(h)
                names.append(n)
    handles.append(plt.Line2D([], [], marker="o", linestyle="none", markerfacecolor="none",
                              markeredgecolor="#b00020", label="silent wrong answer"))
    names.append("silent wrong answer (gsql2rsql q5, 10-hop cap)")
    ax.legend(handles, names, loc="center", fontsize=8.5)
    for a in axes[4:7]:
        a.set_xlabel("Graph size (nodes, log)")
    fig.suptitle("Query track: end-to-end time by graph size (lower is better). Only completed runs are plotted.",
                 fontsize=13, y=1.0)
    fig.tight_layout(rect=(0, 0.03, 1, 0.98))
    caption(fig, f"{SOURCE} In-app engines: Databricks App MEDIUM/LARGE/XLARGE. Warehouse engines: serverless "
                 "Small (all sizes) and Medium (10M, 15M), client in a serverless job, result cache off.")
    save(fig, "latency-by-size.png", IMAGES)


def chart_warehouse_by_size(summary, qids):
    """SQL translators: warm time per query against size, Small warehouse line plus Medium points."""
    import matplotlib.cm as cm

    fig, axes = plt.subplots(1, 2, figsize=(14, 5.2), sharey=True)
    qcolors = {q: cm.tab10(i) for i, q in enumerate(qids)}
    for ax, eng in zip(axes, ("gsql2rsql_warehouse", "prograph_warehouse")):
        for q in qids:
            for wh in ("Small", "Medium"):
                pts = _series(summary, f"{eng} ({wh})", q, _warm)
                if not pts:
                    continue
                if wh == "Small":
                    ax.plot(*zip(*pts), color=qcolors[q], marker="o", markersize=4, label=q)
                else:
                    ax.scatter(*zip(*pts), color=qcolors[q], marker="*", s=110, edgecolor="black", linewidth=0.4,
                               zorder=5)
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.set_xlabel("Graph size (nodes, log)")
        ax.set_title(BASE_SHORT[eng].replace(" on warehouse", ""))
    axes[0].set_ylabel("ms, warm median (log)")
    axes[1].scatter([], [], marker="*", s=110, color="#999999", edgecolor="black", linewidth=0.4,
                    label="Medium warehouse (10M, 15M)")
    axes[1].legend(fontsize=8, loc="center left", bbox_to_anchor=(1.01, 0.5))
    fig.suptitle("Cypher-to-SQL translators on a serverless SQL warehouse, 100k to 15M nodes", fontsize=13, y=1.0)
    fig.tight_layout(rect=(0, 0.05, 1, 0.97))
    caption(fig, f"{SOURCE} Lines: Small warehouse. Stars: Medium warehouse. gsql2rsql q2 does not translate; its "
                 "q5 answer is wrong at every size (10-hop cap).")
    save(fig, "warehouse-latency-by-size.png", IMAGES)


def chart_memory(summary):
    """Peak memory by size: measured points (open, and peak through queries and reload), projected dashed lines."""
    import numpy as np
    from graphbench import summarize as sm

    fig, ax = plt.subplots(figsize=(11.5, 6))
    limits = {}
    for eng in ("relate_databricks_app", "networkx_databricks_app"):
        fit = []
        for size in sm.SIZE_ORDER:
            lb = f"{eng} ({size})"
            ls, mk, _ = SIZE_STYLE[size]
            opn = _series(summary, lb, "_setup", lambda r: r.get("peak_rss_mb"))
            for ds in sm.DATASET_ORDER:
                rec = summary.get((lb, ds, "_setup"))
                if rec and (rec.get("compute") or {}).get("memory_limit_mb"):
                    limits[size] = rec["compute"]["memory_limit_mb"]
            if opn:
                ax.plot(*zip(*opn), color=color(lb), marker=mk, linestyle=ls, markersize=5,
                        label=f"{short(lb)}: open (measured)")
            if size == "XLARGE":
                fit = [(n, v) for n, v in opn if n >= 1e6]
            oom = [(summary[(lb, ds, '_setup')]['scale']['nodes'], limits.get(size, 0))
                   for ds in sm.DATASET_ORDER if (summary.get((lb, ds, "_setup")) or {}).get("status") == "oom"]
            if oom:
                ax.scatter(*zip(*oom), marker="X", s=90, color=color(lb), edgecolor="black", linewidth=0.5,
                           zorder=5)
        if fit:
            k, b = np.polyfit([n / 1e6 for n, _ in fit], [v for _, v in fit], 1)
            xs = np.array([max(n for n, _ in fit) / 1e6, 15.06])
            ax.plot(xs * 1e6, k * xs + b, color=BASE_COLORS[eng], linestyle=(0, (2, 2)), linewidth=1.2,
                    label=f"{BASE_SHORT[eng]}: open, projected ({k / 1024:.1f} GB per million nodes)")
    for size, limit in limits.items():
        ax.axhline(limit, color="#b00020", linestyle=SIZE_STYLE[size][0], linewidth=1)
        ax.annotate(f"{size} limit {limit / 1024:.0f} GB", xy=(0.01, limit), xycoords=("axes fraction", "data"),
                    xytext=(0, 3), textcoords="offset points", color="#b00020", fontsize=8.5)
    ax.scatter([], [], marker="X", s=80, color="#777777", edgecolor="black", linewidth=0.5,
               label="setup ran out of memory (plotted at the limit)")
    ax.set_xscale("log")
    ax.set_ylim(0, 110_000)
    ax.set_xlabel("Graph size (nodes, log scale; edges about 4x)")
    ax.set_ylabel("Peak RSS after opening the graph (MB)")
    ax.legend(fontsize=7.5, loc="upper left", ncol=2)
    ax.set_title("Memory of the in-app engines after opening the graph: measured (solid) and projected (dashed)")
    fig.tight_layout(rect=(0, 0.05, 1, 1))
    caption(fig, f"{SOURCE} Measured = setup-row peak RSS. Projection = linear fit to XLARGE measurements from 1M "
                 "nodes up. Queries and the in-place reload need more (Relate's reload holds two copies).")
    save(fig, "memory-by-size.png", IMAGES)


def chart_ceiling(summary):
    from graphbench import summarize as sm

    cs = sm.ceilings(summary)
    if not cs:
        return
    groups = [("relate_databricks_app", "query"), ("networkx_databricks_app", "query"),
              ("networkx_analysis_databricks_app", "analysis")]
    names = {"relate_databricks_app": "Relate, query track", "networkx_databricks_app": "NetworkX, query track",
             "networkx_analysis_databricks_app": "NetworkX, analysis track"}

    def m(d):
        n = sm._nodes(summary, d)
        return (n or 0) / 1e6

    fig, ax = plt.subplots(figsize=(11, 5.2))
    w = 0.26
    ymax = 1
    for i, (eng, _) in enumerate(groups):
        for j, size in enumerate(sm.SIZE_ORDER):
            c = next((c for c in cs if c["size"] == size and c["engine"] == eng), None)
            if not c:
                continue
            x = j + (i - 1) * w
            ok = m(c["largest_fully_ok"])
            b = ax.bar(x, ok, w * 0.92, color=BASE_COLORS[eng], label=names[eng] if j == 0 else None)
            top = ok
            if c["not_conclusive"]:
                nc = max(m(d) for d in c["not_conclusive"])
                if nc > ok:
                    ax.bar(x, nc - ok, w * 0.92, bottom=ok, color="white", edgecolor=BASE_COLORS[eng],
                           hatch="////", linewidth=0.8)
                    top = nc
            txt = f"{ok:.1f}M"
            if c["first_failure"]:
                f = m(c["first_failure"])
                ax.plot([x - w / 2, x + w / 2], [f, f], color="#b00020", linewidth=2)
                txt += f"\nfails {f:.0f}M"
                top = max(top, f)
            else:
                txt += f"\nno failure\nto {m(c['largest_tried']):.0f}M"
            ax.annotate(txt, (x, top), xytext=(0, 3), textcoords="offset points", ha="center", va="bottom",
                        fontsize=7.5)
            ymax = max(ymax, top)
    ax.bar(0, 0, color="white", edgecolor="#555555", hatch="////", label="not conclusive (harness limit, not rerun)")
    ax.plot([], [], color="#b00020", linewidth=2, label="first size with a failure")
    lim = {c["size"]: c["memory_limit_mb"] for c in cs}
    ax.set_xticks(range(len(sm.SIZE_ORDER)))
    ax.set_xticklabels([f"{s}\n{lim[s] / 1024:.0f} GB memory limit" for s in sm.SIZE_ORDER])
    ax.set_ylabel("Graph size (million nodes)")
    ax.set_ylim(0, ymax * 1.45)
    ax.legend(loc="upper left", fontsize=8.5)
    ax.set_title("Largest graph where every setup and query row is ok, by Databricks App compute size")
    fig.tight_layout(rect=(0, 0.06, 1, 1))
    caption(fig, f"{SOURCE} Reported status: stall-guard timeouts at >= 95% of the memory limit count as out of "
                 "memory (inferred). Reloads are not included; see results/SUMMARY.md.")
    save(fig, "app-size-ceiling.png", IMAGES)


def chart_retrieval_1m(summary, qids):
    """Retrieval head-to-head at 1M nodes: warm time per query, one bar per tool (largest app or Small warehouse)."""
    import numpy as np

    tools = [("relate_databricks_app (XLARGE)", "Relate (app, XLARGE)"),
             ("networkx_databricks_app (XLARGE)", "NetworkX (app, XLARGE)"),
             ("gsql2rsql_warehouse (Small)", "gsql2rsql (Small warehouse)"),
             ("prograph_warehouse (Small)", "prograph (Small warehouse)")]
    fig, ax = plt.subplots(figsize=(13, 5.4))
    w = 0.2
    x = np.arange(len(qids))
    for i, (lb, name) in enumerate(tools):
        for j, q in enumerate(qids):
            rec = summary.get((lb, "s1m", q))
            xi = x[j] + (i - 1.5) * w
            if not rec or rec["status"] != "ok":
                ax.annotate("translate\nerror", (xi, 0.3), ha="center", va="bottom", fontsize=6.5,
                            color="#b00020")
                continue
            v = _warm(rec)
            wrong = rec["correctness_flag"] == "silent_wrong_answer"
            ax.bar(xi, v, w * 0.92, color=BASE_COLORS[lb.split()[0]], edgecolor="#b00020" if wrong else "none",
                   linewidth=1.8 if wrong else 0, hatch="xx" if wrong else None, label=name if j == 0 else None)
            ax.annotate(f"{fmt_s(v / 1000)} s" if v >= 1000 else f"{v:.1f} ms" if v < 10 else f"{v:.0f} ms",
                        (xi, v), xytext=(0, 2), textcoords="offset points", ha="center", va="bottom", fontsize=6.5,
                        rotation=90)
    ax.bar(0, 0, color="white", edgecolor="#b00020", hatch="xx", label="wrong answer (gsql2rsql q5: 42 of 385 rows)")
    ax.set_yscale("log")
    ax.set_ylim(0.05, 2e6)
    ax.set_xticks(x)
    ax.set_xticklabels(qids, fontsize=9)
    ax.set_ylabel("ms, warm median (log scale)")
    ax.legend(fontsize=8.5, loc="upper left", ncol=3)
    ax.set_title("Retrieval at 1M nodes: time per query by tool (lower is better)")
    fig.tight_layout(rect=(0, 0.05, 1, 1))
    caption(fig, f"{SOURCE} Every bar not marked wrong matches the reference answer. App times are measured in the "
                 "app process; warehouse times from a serverless job, result cache off.")
    save(fig, "retrieval-1m.png", IMAGES)


def chart_analysis_by_size(summary):
    """Analysis track: time per algorithm against graph size, NetworkX in each app size vs nodeweave on serverless
    Spark."""
    from graphbench import summarize as sm
    from graphbench.analysis import spec as analysis_spec

    algos = analysis_spec.algorithm_ids()
    fig, axes = plt.subplots(2, 3, figsize=(15, 8), sharex=True)
    for ax, a in zip(axes.ravel(), algos):
        for size in sm.SIZE_ORDER:
            lb = f"networkx_analysis_databricks_app ({size})"
            pts = _series(summary, lb, a, _warm)
            if pts:
                ls, mk, _ = SIZE_STYLE[size]
                ax.plot(*zip(*pts), color=color(lb), linestyle=ls, marker=mk, markersize=4, linewidth=1.4,
                        label=f"NetworkX in app ({size})")
        pts = _series(summary, "nodeweave_serverless", a, _warm)
        if pts:
            ax.plot(*zip(*pts), color=BASE_COLORS["nodeweave_serverless"], marker="o", markersize=4.5,
                    linewidth=2, label="nodeweave on serverless Spark")
        for sz in sm.CLUSTER_ORDER:
            lb = f"graphframes_classic ({sz})"
            pts = _series(summary, lb, a, _warm)
            if pts:
                ls, mk, _ = SIZE_STYLE[sz]
                ax.plot(*zip(*pts), color=color(lb), linestyle=ls, marker=mk, markersize=4.5, linewidth=1.6,
                        label=f"GraphFrames classic ({sz})")
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.set_title(a, fontsize=10.5)
        ax.set_ylabel("ms (log)")
    for ax in axes[1]:
        ax.set_xlabel("Graph size (nodes, log)")
    axes[0][0].legend(fontsize=7.5, loc="upper left")
    fig.suptitle("Analysis track: time per algorithm by graph size (lower is better). NetworkX lines end where "
                 "the app runs out of memory.", fontsize=12.5, y=1.0)
    fig.tight_layout(rect=(0, 0.04, 1, 0.98))
    caption(fig, "Source: results/runs/*.jsonl (exported by scripts/export_final_results.py and "
                 "scripts/export_graphframes_results.py). NetworkX: warm median in the app. "
                 "nodeweave: cold run on serverless Spark. GraphFrames: cold run on classic r6i.xlarge job clusters "
                 "(2/4/8 workers; Louvain unsupported).")
    save(fig, "analysis-by-size.png", IMAGES)


def engine_charts():
    summary, qids, _ = _engine_data()
    if not summary:
        print("no results/runs/*.jsonl yet; skipping engine charts")
        return
    chart_retrieval_1m(summary, qids)
    chart_analysis_by_size(summary)
    chart_latency_by_size(summary, qids)
    chart_warehouse_by_size(summary, qids)
    chart_memory(summary)
    chart_ceiling(summary)


if __name__ == "__main__":
    if "--engines-only" not in sys.argv:
        chart_sweep()
        chart_reload()
        chart_same_source()
        chart_incremental()
        chart_agent()
    engine_charts()
