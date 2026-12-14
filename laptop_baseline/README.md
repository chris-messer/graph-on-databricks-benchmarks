# Laptop baseline: Relate vs NetworkX

> **Laptop-only results.** This is the original benchmark from [chris-messer/relate-vs-networkx-benchmarks](https://github.com/chris-messer/relate-vs-networkx-benchmarks), kept unchanged apart from file paths. It measures a random graph on one laptop and has no Databricks component. The Databricks comparison is in the [main README](../README.md).

**TL;DR.** This repo compares two ways to hold a graph in a Python program: [Relate](https://github.com/relatedb/relate) 1.5.0, an embedded graph database, and [NetworkX](https://networkx.org) 3.3, a Python graph library. NetworkX is faster when you build the graph from source data once per job and then analyze it. Relate is faster when the graph is saved on disk and changes in small durable updates, or when you reopen a saved graph instead of rebuilding it. The repo contains the benchmark scripts, the raw results as JSON Lines files, and five charts. All numbers come from one laptop, so read them as a snapshot, not a general result.

## What is being compared

**Relate** is an embedded graph database. You query it with Cypher, a graph query language (`MATCH (a)-[r]->(b) RETURN ...`). It runs inside your process rather than as a separate server. It stores the graph in a local file or folder, and it holds the whole graph in memory while it runs.

**NetworkX** is a Python graph library. The graph is a Python object in memory. NetworkX has no query language and no storage engine of its own. To save a graph you serialize it yourself. These benchmarks use `pickle`, Python's built-in object serializer.

The practical difference: Relate is a database that keeps the graph on disk between runs, and NetworkX is an in-memory object that you rebuild or reload each time.

Three terms come up throughout:

- **Reopen vs rebuild.** To reopen is to open a Relate store that already exists on disk. To rebuild is to construct the NetworkX graph again from source data, because NetworkX has no store to reopen.
- **Durable write.** A write that is safely on disk, so it survives a crash or restart. Relate makes writes durable with a WAL (write-ahead log): it records each change in a log file on disk before it counts as done. A NetworkX change is only in memory until you save the whole graph again.
- **Fresh process vs warm in-process.** A fresh process is a new program start for each call, which pays for startup, imports, and loading the graph. Warm in-process means the program is already running and the graph is already loaded, so only the query itself is timed.

## The test setup

**The graph.** A random directed graph with about 4 edges per node, at three sizes:

| Nodes | Edges |
|---|---|
| 10k | 40k |
| 100k | 400k |
| 1M | 4M |

Edge endpoints are drawn uniformly at random (seed 0), so there are no hub nodes. Parallel edges are allowed, so NetworkX uses a `MultiDiGraph`. Each edge has one of three relationship types: `KNOWS`, `LIKES`, or `WORKS_WITH`. In Relate, every edge has the label `R` and the type is stored in a `kind` property.

**The machine and versions.** One Apple arm64 laptop with 64 GB of RAM and Python 3.12.7. The Relate numbers were measured with relate-db 1.5.0 and the NetworkX numbers with NetworkX 3.3.

**How data is loaded.** The tests use three sources of data:

- **Generated in memory.** The basic-operations test builds the graph from edges generated in the process. NetworkX builds from a pandas DataFrame already in memory. Relate loads in batches using Cypher `UNWIND`, which takes a list of rows and runs one statement per row. The script sends 5,000 rows per batch, creating the nodes first and then the edges.
- **Parquet.** Parquet is a compact columnar file format. The other tests write the same graph to Parquet files, which stand in for a Delta source. Delta is a table format that stores data as Parquet files plus a transaction log. No Delta read was measured. NetworkX and the Relate `UNWIND` path both read the Parquet edges.
- **CSV.** Relate can also bulk-load with `LOAD CSV`, a Cypher clause that reads rows from a CSV file. That path is tested once, in the same-source build test below.

## Which tool to use

**Use NetworkX when:**

- The graph fits in RAM and you build it once per job, then analyze it. Rebuilding from Parquet takes about 1.2 s at 400k edges and 15 s at 4M, and you only pay that once.
- You need graph algorithms (PageRank, centrality, community detection, shortest weighted paths). Relate has no algorithm library, only Cypher path queries.
- Your workflow is notebooks or batch pipelines reading from Delta or Parquet, and nothing needs to persist between runs.
- You mostly read and rarely write. NetworkX warm lookups are about 35x faster than Relate's per query (0.0006 ms vs 0.020 ms), though both are far below anything a person would notice.

**Use Relate when:**

- The graph changes in small durable updates. A single edge write costs 0.3 ms in Relate. In NetworkX the add is nearly free, but making it durable means re-saving the whole graph, which costs about 300 ms at 100k edges.
- The store persists between runs, and you reopen it rather than rebuild it. Reopen is about 4x faster than rebuilding NetworkX from Parquet: 0.31 s vs 1.20 s at 400k edges, 3.5 s vs 14.7 s at 4M.
- Agents or tools call the graph once per query, each from a fresh process. A Relate CLI (command-line tool) call costs about 263 ms, including process startup. A fresh NetworkX process that loads a pickle costs about 657 ms.
- You want Cypher as the interface, either for agents writing queries or for compatibility with Neo4j tools over Bolt (Neo4j's network protocol) or MCP (the Model Context Protocol, which lets agents call tools).

**Do not use Relate when:**

- You rebuild the graph from source on every run. Relate's build path is slower than NetworkX's: 8 s vs 1.2 s at 400k edges, 97 s vs 15 s at 4M (`LOAD CSV` is no faster).
- The graph must fit in RAM. Both engines used about 5 to 6 GB of memory at 4M edges, and Relate has no spill-to-disk.
- You need multiple concurrent writers. Relate stores are single-process.
- You need large result sets in one query. At 4M rows the default 256 MB expression memory limit (Relate's cap on the memory one query can use to evaluate and hold its results) stopped a full scan, and the 1M run required `RELATE_EXPRESSION_MEMORY_LIMIT=8gib`. Paginate instead when you can.

**Combined pattern:** keep the durable graph in Relate and run NetworkX on query results when you need algorithms. If Delta is the source of truth, the simpler design is usually to load from Delta into NetworkX per job. Only add a Relate store if you can update it incrementally rather than rebuilding it.

## Running in an agent sandbox with Delta source data

Scenario: an AI agent runs in a sandbox (an isolated environment that runs its code), loads tables from Delta, and runs graph operations on them.

**Recommendation for this pattern: NetworkX fits better.** Relate is the better choice only if one of these holds:

- The sandbox keeps state across sessions on a persistent volume, so the store is reopened rather than rebuilt.
- The store is synced from Delta incrementally (for example with Delta change data feed) instead of rebuilt.
- Agents query with Cypher, or the graph is exposed over MCP with `relate serve --mcp`.
- Writes are small and frequent. The single-edge write costs in the results below apply here.

Why NetworkX fits the load-then-compute pattern:

- You pay the load cost once per job. Rebuilding from Parquet is quick at the sizes measured here.
- Both backends pay the same Delta read cost, so the Delta read can dominate and shrink the gap.
- Sandboxes are often ephemeral. If the store is not persisted, Relate has to rebuild from Delta, and its build path is about 7 times slower than NetworkX's (see [How long to build the graph from the same source file?](#how-long-to-build-the-graph-from-the-same-source-file)).
- NetworkX has graph algorithms (PageRank, centrality, community detection). Relate has Cypher path queries but no algorithm library.
- NetworkX is pure Python. Relate is a native binary.

Operational notes for Relate in a sandbox:

- Telemetry is on by default. Turn it off in the sandbox image with `relate telemetry off`.
- Each store is single-process. That works for one agent, but several agents cannot share one store.
- The whole graph must fit in memory, as noted above.
- Full-result queries can hit the expression memory limit described above. Raise it as described there, or paginate.
- Pin the version with `relate-db==1.5.0`. If your package index only has an older version, install the wheel from the [v1.5.0 release](https://github.com/relatedb/relate/releases/tag/v1.5.0).

Before choosing, measure these in your environment:

- The Delta read time for your tables, since it is shared by both backends.
- Graph size against the sandbox memory limit.
- Whether the agent writes back to the graph.
- Whether sessions are one-shot or repeated.

These benchmarks did not measure Delta reads.

For graphs that do not fit in sandbox memory, distributed graph processing on a Spark cluster (Spark GraphFrames) is likely a better fit than either option in a sandbox.

## Results

All times are in seconds unless noted. "Median of 3" means the middle of three runs. Each of the five sections below answers one question. The [Reproducing](#reproducing) section maps each one to the script command and results-file entries that produced it.

### How fast do the basic operations run?

This test builds the graph, scans every edge, runs a 2-hop query, saves and reloads it, and records size on disk and memory use. Each cell is a single run with no warm-up. Each backend runs in its own process, so memory is not shared.

Read the table by row pair: for each size, compare Relate with NetworkX.

| Size (nodes / edges) | Backend | Build | Full edge scan | 2-hop query (ms, mean) | Reopen or reload | Save | On-disk | Peak RSS |
|---|---|---|---|---|---|---|---|---|
| 10k / 40k | Relate | 0.72 | 0.11 | 0.039 | 0.037 | n/a | 0.74 MB | 157 MB |
| 10k / 40k | NetworkX | 0.069 | 0.028 | 0.0022 | 0.012 | 0.019 | 1.28 MB | 177 MB |
| 100k / 400k | Relate | 8.01 | 1.26 | 0.038 | 0.275 | n/a | 7.9 MB | 713 MB |
| 100k / 400k | NetworkX | 1.19 | 0.19 | 0.0047 | 0.184 | 0.325 | 13.6 MB | 771 MB |
| 1M / 4M | Relate | 93.2 | 15.7 | 0.051 | 3.62 | n/a | 82 MB | 5,455 MB |
| 1M / 4M | NetworkX | 14.6 | 1.93 | 0.0044 | 2.00 | 3.27 | 148 MB | 6,201 MB |

What each column means:

- **Build.** Time to create the graph. Relate builds with `UNWIND` batches (a `MATCH` for each endpoint plus a `CREATE` per edge). NetworkX builds from a DataFrame that is already in memory, so its build time excludes any file read.
- **Full edge scan.** Time to return every edge as a (source, destination, type) row. Relate's 1M scan needs `RELATE_EXPRESSION_MEMORY_LIMIT=8gib`.
- **2-hop query.** Starting from one node, follow two edges and count the distinct nodes reached. The value is the mean time per query over 200 randomly chosen start nodes, in milliseconds.
- **Reopen or reload.** For Relate, close the store, open it again, and run a count query. For NetworkX, load the pickle file back into memory. This is measured inside the same process that built the graph, so it is not the same test as the restart test below.
- **Save.** Time to pickle the NetworkX graph to disk. Relate writes to its store as it builds, so there is no separate save step.
- **On-disk.** Size of the Relate store folder, or of the NetworkX pickle file.
- **Peak RSS.** Peak resident memory of the process (RSS is the physical memory the process holds). It includes the numpy and pandas imports and the generated edge data.

![Build and full edge scan time by graph size](../images/laptop_baseline/sweep-build-and-scan.png)

Takeaway: NetworkX builds and scans this graph roughly 4 to 10 times faster than Relate at every size. The y-axis is logarithmic, so equal bar ratios are equal steps.

### How long to get a usable graph back after a restart?

This test measures the time for a brand-new process to get a queryable graph. Relate reopens the saved store. NetworkX has no store, so it reads the Parquet edge file and rebuilds the graph. Each measurement runs in a fresh process and includes importing the library. Median of 3.

Read the table as time until the graph is ready, in seconds.

| Size | Relate reopen | NetworkX rebuild from Parquet |
|---|---|---|
| 100k / 400k | 0.306 | 1.202 |
| 1M / 4M | 3.467 | 14.664 |

![Relate reopen vs NetworkX rebuild from Parquet](../images/laptop_baseline/reload-vs-rebuild.png)

Takeaway: reopening an existing Relate store is about 4 times faster than rebuilding NetworkX from Parquet at both sizes.

### How long to build the graph from the same source file?

The basic-operations test gave NetworkX a head start, because its DataFrame was already in memory. This test starts both backends from the same files and includes the file read. Relate is loaded two ways:

- **UNWIND batches.** Python reads the Parquet file and sends rows to Relate in batches of 5,000 through the Python API.
- **LOAD CSV.** The Relate command-line tool reads CSV files. Each file is limited to about 8 MiB for local loads, so the CSV is split into chunks of 300k rows and the tool is run once per chunk.

NetworkX reads the Parquet file and builds the graph. The 100k size is the median of 3 runs. The 1M size is a single run per method.

Read the table as build time in seconds from the same data.

| Size | Relate UNWIND batches | Relate LOAD CSV | NetworkX from Parquet |
|---|---|---|---|
| 100k / 400k | 8.387 | 6.582 | 1.175 |
| 1M / 4M | 97.10 | 115.00 | 14.98 |

![Build from the same source data](../images/laptop_baseline/same-source-build.png)

Takeaway: when both start from the same file, NetworkX builds about 6 to 7 times faster than Relate with `UNWIND` batches. `LOAD CSV` does not close the gap at 1M (single run).

### What does it cost to add new edges to an existing graph?

This test starts from the 100k-node, 400k-edge graph and adds new edges, then makes the change durable. Median of 3 trials.

- **Relate** adds each batch with `UNWIND` and each write goes through the WAL.
- **NetworkX** adds the batch in memory, which is fast but not durable. To make the change survive a restart, the whole graph must be pickled to disk again. That cost barely depends on the batch size, because the full graph is written each time.

Read the table as seconds to add a batch durably. For NetworkX, add the two columns for the durable cost: 0.30 s at 1k edges, 0.34 s at 10k, and 0.65 s at 100k.

| Batch | Relate add | NetworkX add | NetworkX pickle re-save |
|---|---|---|---|
| 1k edges | 0.0233 | 0.0023 | 0.2986 |
| 10k edges | 0.1795 | 0.0234 | 0.3162 |
| 100k edges | 1.9907 | 0.2273 | 0.4206 |

![Incremental writes](../images/laptop_baseline/incremental-writes.png)

Takeaway: Relate is cheaper for small durable updates (1k and 10k edge batches, and especially single edges) because NetworkX has to re-save the whole graph. At 100k-edge batches NetworkX is cheaper. The NetworkX bar is the add median plus the pickle re-save median.

Single-edge writes. Each edge is one autocommit statement, which means one statement that commits on its own, so each edge is its own durable write. Relate was sampled 200 times. The NetworkX `add_edge` plus pickle re-save was sampled 10 times, because each sample takes about 300 ms.

| Operation | Median | p95 (95th percentile) |
|---|---|---|
| Relate single-edge write | 0.298 ms | 0.735 ms |
| NetworkX `add_edge` only | 0.0016 ms | n/a |
| NetworkX `add_edge` plus pickle re-save | 303.8 ms | n/a (10 samples) |

### What does one call cost for an agent that runs a query per call?

Some agents start a new process for every graph query. This test measures that pattern on the 100k-node store: a one-hop count (how many edges leave node 12345). Fresh-process rows are the median of 10 wall-clock runs (elapsed real time). The warm rows are the mean over 1,000 random start nodes, with the graph already loaded.

Read the table as time per call, in milliseconds.

| Call pattern | Time |
|---|---|
| Python interpreter start only (baseline) | 30 ms |
| Relate CLI, fresh process | 263 ms |
| Relate Python, fresh process (includes `import relate`) | 542 ms |
| NetworkX from pickle, fresh process (includes unpickling, which means loading the pickle) | 657 ms |
| Relate, warm in-process | 0.020 ms |
| NetworkX, warm in-process | 0.00056 ms |

![Per-call cost from a fresh process](../images/laptop_baseline/agent-per-call.png)

Takeaway: a one-off Relate CLI call is about 2.5 times faster than starting a fresh NetworkX process and unpickling. The warm in-process rows are sub-millisecond and on a different scale, so they appear in the table only.

## Caveats

- One machine, one random graph (uniform degrees, no hubs), and a single run for the 1M builds in the same-source test. Real graphs with hub nodes will change traversal costs.
- The basic-operations runs used one run per cell with no warm-up, so differences under about 2x are noise. Sub-millisecond timings, such as the 2-hop query, are noisy. In an earlier run of the same test on relate-db 1.4.0 (results in git history, commit 60a7106, file `results.jsonl` in the original repo), these timings differed from the 1.5.0 run by up to 37%, so treat them as order-of-magnitude only.
- Parquet on local disk stands in for Delta. No Delta or network read was measured, so a real Delta source will change the restart and build numbers for both.
- NetworkX builds in the basic-operations test start from a DataFrame already in memory. The same-source build test is the fair build comparison, since both backends start from the same file.
- Relate's CLI has telemetry on by default. The benchmark subprocesses ran with `RELATE_TELEMETRY=off`. Run `relate telemetry off` to change your own setting.
- Peak RSS includes the numpy and pandas imports and the generated edge data in each process.

## Reproducing

Install the dependencies:

```bash
pip install "relate-db==1.5.0" networkx pandas pyarrow numpy
```

If your package index has an older `relate-db`, install the 1.5.0 wheel from the [v1.5.0 release](https://github.com/relatedb/relate/releases/tag/v1.5.0).

The same-source build and per-call tests call the Relate CLI. Download the 1.5.0 binary for your platform from the same release, then point the scripts at it:

```bash
export RELATE_CLI=/path/to/relate
```

Run the basic-operations test for each size, using the expression memory limit for the 1M size:

```bash
python laptop_baseline/bench.py --backend relate --n 10000 --m 40000
python laptop_baseline/bench.py --backend networkx --n 10000 --m 40000
python laptop_baseline/bench.py --backend relate --n 100000 --m 400000
python laptop_baseline/bench.py --backend networkx --n 100000 --m 400000
RELATE_EXPRESSION_MEMORY_LIMIT=8gib python laptop_baseline/bench.py --backend relate --n 1000000 --m 4000000
python laptop_baseline/bench.py --backend networkx --n 1000000 --m 4000000
```

Run the other tests in order. Each reads the stores and files that earlier steps create:

```bash
python laptop_baseline/bench_extra.py --item prep
python laptop_baseline/bench_extra.py --item reload
python laptop_baseline/bench_extra.py --item build
python laptop_baseline/bench_extra.py --item incr
python laptop_baseline/bench_extra.py --item agent
```

Both scripts write under `/tmp/relate_bench` by default. The restart, incremental write, and per-call tests need the Relate stores and NetworkX pickles that `bench.py` writes, so run the basic-operations test first.

The scripts and results files use short internal names. This table maps them to the sections above:

| Section | Script option | `item` value in the results file |
|---|---|---|
| How fast do the basic operations run? | `bench.py` (no option) | none (rows have `backend`, `n`, `m`) |
| (setup: writes Parquet and CSV source files) | `--item prep` | `prep` |
| How long to get a usable graph back after a restart? | `--item reload` | `1_reload` |
| How long to build the graph from the same source file? | `--item build` | `2_build_same_source` |
| What does it cost to add new edges to an existing graph? | `--item incr` | `3_incremental_batch`, `3_single_edge_write` |
| What does one call cost for an agent that runs a query per call? | `--item agent` | `4_agent_per_call` |

## Files

- `laptop_baseline/bench.py` runs the basic-operations test for one backend and size. It prints a `RESULT` line with timings, memory, and store size.
- `laptop_baseline/bench_extra.py` runs the other four tests (`--item prep|reload|build|incr|agent`, see the table above). Each measurement that needs a fresh interpreter runs in its own subprocess.
- `make_charts.py` (repo root) regenerates the PNGs in `images/laptop_baseline/` from the files in `results/laptop_baseline/` (needs `matplotlib`).
- `results/laptop_baseline/sweep-relate-1.5.0.jsonl` has the basic-operations results, one JSON object per line. ("Sweep" is the script's name for running every size.)
- `results/laptop_baseline/extra-items-1-4-relate-1.5.0.jsonl` has the results of the restart, same-source build, incremental write, and per-call tests, plus the `prep` rows that record source file sizes.
- `images/laptop_baseline/` has the five charts used above.
