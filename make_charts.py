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
ENGINE_COLORS = {
    "relate_databricks_app": "#1f5fa8", "relate_local": "#6f9fd6",
    "networkx_databricks_app": "#d9822b", "networkx_local": "#f0c28f",
    "gsql2rsql_warehouse (from app)": "#2a9d6f", "gsql2rsql_warehouse (from laptop)": "#8fd1b5",
    "prograph_warehouse (from app)": "#8a4fbf", "prograph_warehouse (from laptop)": "#c6a6e3",
}
SHORT = {
    "relate_databricks_app": "Relate in app", "relate_local": "Relate on laptop",
    "networkx_databricks_app": "NetworkX in app", "networkx_local": "NetworkX on laptop",
    "gsql2rsql_warehouse (from app)": "gsql2rsql on warehouse (from app)",
    "gsql2rsql_warehouse (from laptop)": "gsql2rsql on warehouse (from laptop)",
    "prograph_warehouse (from app)": "prograph on warehouse (from app)",
    "prograph_warehouse (from laptop)": "prograph on warehouse (from laptop)",
}
FAIL_TEXT = {"translate_error": "translate\nerror", "timeout": "timeout", "oom": "OOM", "error": "error",
             "unsupported": "n/a"}
APP_LABELS = ["relate_databricks_app", "networkx_databricks_app", "gsql2rsql_warehouse (from app)",
              "prograph_warehouse (from app)"]


def _engine_data():
    from graphbench import spec, summarize

    rows = summarize.load_all()
    if not rows:
        return None, None, None
    return summarize.summarize(rows), spec.query_ids(), rows


def _ds_title(summary, ds):
    for (lb, d, q), rec in summary.items():
        if d == ds and rec.get("scale") and rec["scale"].get("nodes"):
            sc = rec["scale"]
            return f"{ds}: {sc['nodes']:,} nodes / {sc['edges']:,} edges"
    return ds


def chart_latency(summary, qids, datasets=("poc", "s100k", "s1m")):
    datasets = [d for d in datasets if any(k[1] == d and k[0] in APP_LABELS for k in summary)]
    fig, axes = plt.subplots(len(datasets), 1, figsize=(12.5, 3.9 * len(datasets)), squeeze=False)
    for ax, ds in zip(axes[:, 0], datasets):
        labels = [lb for lb in APP_LABELS if any(k[0] == lb and k[1] == ds for k in summary)]
        w = 0.8 / max(1, len(labels))
        ymax = 1
        for i, lb in enumerate(labels):
            for j, q in enumerate(qids):
                rec = summary.get((lb, ds, q))
                x = j - 0.4 + w * (i + 0.5)
                if rec is None:
                    continue
                if rec["status"] != "ok":
                    ax.annotate(FAIL_TEXT.get(rec["status"], rec["status"]), (x, 0.06), xytext=(0, 2),
                                textcoords="offset points", ha="center", va="bottom", fontsize=7, rotation=90,
                                color=ENGINE_COLORS[lb])
                    continue
                v = rec["warm_e2e_ms"] if rec["warm_e2e_ms"] is not None else rec["cold_e2e_ms"]
                wrong = rec["correctness_flag"] == "silent_wrong_answer"
                ax.bar(x, v, w, color=ENGINE_COLORS[lb], hatch="////" if wrong else None,
                       edgecolor="#b00020" if wrong else "none", linewidth=1.2 if wrong else 0,
                       label=SHORT[lb] if j == 0 else None)
                if wrong:
                    ax.annotate("wrong", (x, v), xytext=(0, 2), textcoords="offset points", ha="center",
                                fontsize=7.5, color="#b00020", fontweight="bold")
                ymax = max(ymax, v)
        ax.set_yscale("log")
        ax.set_ylim(0.05, ymax * 80)
        ax.set_xticks(range(len(qids)))
        ax.set_xticklabels([q.replace("_", " ", 1) for q in qids], fontsize=8.5)
        ax.set_ylabel("ms, warm median (log)")
        ax.set_title(_ds_title(summary, ds))
        handles = [Patch(color=ENGINE_COLORS[lb], label=SHORT[lb]) for lb in labels]
        handles.append(Patch(facecolor="white", edgecolor="#b00020", hatch="////", label="silent wrong answer"))
        ax.legend(handles=handles, loc="upper left", fontsize=8, ncol=3)
    fig.suptitle("End-to-end query time measured inside the Databricks App (lower is better)", fontsize=13, y=1.0)
    fig.tight_layout(rect=(0, 0.03, 1, 0.99))
    caption(fig, "Source: results/runs/*.jsonl. Client = benchmark-runner app (MEDIUM). Warehouse = serverless "
                 "Small, result cache off. Median of warm runs; failures are labelled at the axis.")
    save(fig, "latency-by-engine.png", IMAGES)


def chart_server_vs_client(summary, qids, ds="s100k"):
    labels = [lb for lb in ("gsql2rsql_warehouse (from app)", "prograph_warehouse (from app)")
              if any(k[0] == lb and k[1] == ds for k in summary)]
    if not labels:
        return
    fig, axes = plt.subplots(1, len(labels), figsize=(6.2 * len(labels), 4.4), squeeze=False)
    for ax, lb in zip(axes[0], labels):
        xs, eng, over, names = [], [], [], []
        for j, q in enumerate(qids):
            rec = summary.get((lb, ds, q))
            if not rec or rec["status"] != "ok" or rec["warm_engine_ms"] is None:
                continue
            xs.append(len(xs))
            eng.append(rec["warm_engine_ms"] / 1000)
            over.append(max(0.0, (rec["warm_e2e_ms"] - rec["warm_engine_ms"]) / 1000))
            names.append(q.split("_", 1)[0])
        ax.bar(xs, eng, 0.6, color=ENGINE_COLORS[lb], label="warehouse time (query history)")
        ax.bar(xs, over, 0.6, bottom=eng, color="#cccccc", label="client, network, fetch, translate")
        ax.set_xticks(xs)
        ax.set_xticklabels(names)
        ax.set_ylabel("Seconds, warm median")
        ax.set_title(SHORT[lb])
        ax.legend(loc="upper left", fontsize=8.5)
    fig.suptitle(f"Where warehouse query time goes ({_ds_title(summary, ds)})", fontsize=12.5, y=1.0)
    fig.tight_layout(rect=(0, 0.05, 1, 0.98))
    caption(fig, "Warehouse time = total_time_ms of the statements in query history (excludes result fetch). "
                 "The rest is measured by the app client.")
    save(fig, "warehouse-server-vs-client.png", IMAGES)


def chart_memory(summary):
    from graphbench import summarize as sm

    fig, (ax, ax2) = plt.subplots(1, 2, figsize=(12, 4.6))
    limit = None
    for lb, marker in (("relate_databricks_app", "o"), ("networkx_databricks_app", "s"),
                       ("relate_local", "o"), ("networkx_local", "s")):
        pts, oom, load = [], [], []
        for ds in sm.DATASET_ORDER:
            rec = summary.get((lb, ds, "_setup"))
            if not rec or not rec.get("scale") or not rec["scale"].get("nodes"):
                continue
            n = rec["scale"]["nodes"]
            q_peaks = [r.get("peak_rss_mb") for k, r in summary.items() if k[0] == lb and k[1] == ds]
            peak = max([p for p in q_peaks if p] or [0]) or None
            if rec["compute"] and rec["compute"].get("memory_limit_mb") and lb.endswith("_app"):
                limit = rec["compute"]["memory_limit_mb"]
            if rec["status"] == "oom":
                oom.append((n, peak or 0))
            elif peak:
                pts.append((n, peak))
            if rec["status"] == "ok" and rec.get("load_ms") is not None:
                dl = (rec.get("metrics") or {}).get("download_ms") or 0
                load.append((n, rec["load_ms"] / 1000, dl / 1000))
        style = dict(color=ENGINE_COLORS[lb], marker=marker, linestyle="-" if lb.endswith("_app") else ":")
        if pts:
            ax.plot(*zip(*pts), label=SHORT[lb], **style)
        if oom:
            ax.scatter(*zip(*oom), marker="X", s=120, color=ENGINE_COLORS[lb], zorder=5,
                       label=f"{SHORT[lb]}: killed (OOM)")
        if load:
            ax2.plot([p[0] for p in load], [p[1] for p in load], label=f"{SHORT[lb]}: load/open", **style)
            dl = [p for p in load if p[2]]
            if lb == "relate_databricks_app" and dl:
                ax2.plot([p[0] for p in dl], [p[2] for p in dl], color=ENGINE_COLORS[lb], marker="^",
                         linestyle="--", label="Relate in app: .rl download from volume")
    if limit:
        ax.axhline(limit, color="#b00020", linestyle="--", linewidth=1)
        ax.annotate(f"app memory limit {limit / 1024:.0f} GB (MEDIUM)", xy=(0.02, limit),
                    xycoords=("axes fraction", "data"), xytext=(0, 4), textcoords="offset points",
                    color="#b00020", fontsize=9)
        ax.set_ylim(0, limit * 1.12)
    for a in (ax, ax2):
        a.set_xscale("log")
        a.set_xlabel("Graph size (nodes, log scale; edges about 4x)")
        a.legend(fontsize=8)
    ax.set_ylabel("Peak RSS of the engine process (MB)")
    ax.set_title("Memory: the graph lives in process RAM")
    ax2.set_yscale("log")
    ax2.set_ylabel("Seconds (log)")
    ax2.set_title("Time to get a queryable graph")
    fig.suptitle("In-process engines by graph size: Databricks App (MEDIUM) vs laptop", fontsize=13, y=1.0)
    fig.tight_layout(rect=(0, 0.04, 1, 0.98))
    caption(fig, "Peak RSS includes Python, the engine and the loaded graph. OOM = the runner's watchdog or the "
                 "kernel killed the engine process.")
    save(fig, "in-process-memory-and-load.png", IMAGES)


def chart_correctness(summary, qids, datasets=("poc", "s100k", "s1m")):
    import numpy as np
    from matplotlib.colors import ListedColormap

    cats = ["correct", "silent_wrong_answer", "translate_error", "timeout", "oom", "error", "not run"]
    colors = ["#5bb381", "#d7263d", "#f4a259", "#9b72cf", "#333333", "#999999", "#f2f2f2"]
    labels = [lb for lb in APP_LABELS + ["relate_local", "networkx_local", "gsql2rsql_warehouse (from laptop)",
                                         "prograph_warehouse (from laptop)"]
              if any(k[0] == lb for k in summary)]
    datasets = [d for d in datasets if any(k[1] == d for k in summary)]
    fig, axes = plt.subplots(1, len(datasets), figsize=(4.3 * len(datasets) + 2.5, 0.42 * len(labels) + 2.2),
                             squeeze=False)
    for ax, ds in zip(axes[0], datasets):
        grid = np.full((len(labels), len(qids)), cats.index("not run"))
        for i, lb in enumerate(labels):
            for j, q in enumerate(qids):
                rec = summary.get((lb, ds, q))
                if rec is None:
                    continue
                c = rec["correctness_flag"] if rec["status"] == "ok" else rec["status"]
                grid[i, j] = cats.index(c) if c in cats else cats.index("error")
        ax.imshow(grid, cmap=ListedColormap(colors), vmin=0, vmax=len(cats) - 1, aspect="auto")
        ax.set_xticks(range(len(qids)))
        ax.set_xticklabels([q.split("_", 1)[0] for q in qids])
        ax.set_yticks(range(len(labels)))
        ax.set_yticklabels([SHORT[lb] for lb in labels] if ax is axes[0][0] else [], fontsize=8.5)
        ax.set_title(ds)
        ax.grid(False)
    fig.legend(handles=[Patch(color=c, label=k.replace("_", " ")) for k, c in zip(cats, colors)],
               loc="lower center", ncol=len(cats), fontsize=8.5)
    fig.suptitle("Correctness against the reference answer (Relate, cross-checked with NetworkX)", fontsize=12.5)
    fig.tight_layout(rect=(0, 0.08, 1, 0.95))
    save(fig, "correctness-matrix.png", IMAGES)


def engine_charts():
    summary, qids, _ = _engine_data()
    if not summary:
        print("no results/runs/*.jsonl yet; skipping engine charts")
        return
    chart_latency(summary, qids)
    chart_server_vs_client(summary, qids)
    chart_memory(summary)
    chart_correctness(summary, qids)


if __name__ == "__main__":
    chart_sweep()
    chart_reload()
    chart_same_source()
    chart_incremental()
    chart_agent()
    engine_charts()
