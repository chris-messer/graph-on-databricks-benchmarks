# Graph on Databricks benchmarks

## What this is

Benchmarks of graph workloads on Databricks, on one seeded supply-chain graph at 11 sizes from 100k to 15M nodes. Two evaluations:

- **Retrieval**: answering graph questions (7 Cypher queries) over graph data stored in Delta tables.
- **Analysis**: whole-graph algorithms (PageRank, connected components, Louvain, BFS shortest paths, triangle count, clustering coefficient).

**In one minute.** For retrieval, an engine inside a Databricks App answers in milliseconds but stops at 4M to 5M nodes (app or build memory). SQL translators on a warehouse ran all sizes to 15M at 0.4 to 130 s per query. Only gsql2rsql returned a wrong answer. For analysis, NetworkX in an app is fastest on components and BFS but stops at 5M. nodeweave on serverless Spark ran all six algorithms at 15M, and the two engines agree wherever both ran. Retrieval answers were checked against reference answers that two independent engines agree on (up to 2M nodes); analysis answers against NetworkX, Spark SQL and each other. [Source of truth](#source-of-truth) explains this and names the weak spots.

## Tools evaluated

| Tool | What it is | Track | Where it ran | Sizes tested |
|---|---|---|---|---|
| [Relate](https://github.com/relatedb/relate) 1.5.0 | Embedded Cypher database; the graph is a prebuilt `.rl` file loaded into memory | Retrieval | Databricks App, MEDIUM, LARGE and XLARGE | 100k to 4M |
| [NetworkX](https://networkx.org) 3.3 | Python graph library; each retrieval query is hand-written Python, not Cypher | Retrieval and analysis | Databricks App, MEDIUM, LARGE and XLARGE | 100k to 5M |
| [gsql2rsql](https://pypi.org/project/gsql2rsql/) 0.12.2 | Translates openCypher to Databricks SQL (recursive CTEs) | Retrieval | Serverless SQL warehouse, Small (Medium at 10M and 15M) | 100k to 15M |
| [prograph](https://gitlab.com/briceg/prograph) 1.5.0 | Translates Cypher to SQL through a YAML mapping of tables to labels | Retrieval | Serverless SQL warehouse, Small (Medium at 10M and 15M) | 100k to 15M |
| nodeweave 0.5.0 | Proprietary Databricks library: pure-Python, GraphFrames-style graph algorithms on Spark DataFrames (22 algorithms) | Analysis | Serverless Spark job | 100k to 15M |

**App sizes** are Databricks App compute sizes. Measured memory limits: MEDIUM 8 GB, LARGE 12 GB (not 16), XLARGE 48 GB.

**Why each tool is in one track only.**
- Relate has no algorithm library.
- gsql2rsql and prograph are query translators, not algorithm frameworks.
- nodeweave has no Cypher or other retrieval language.
- NetworkX is in both, because it does both.

## Source of truth

An answer can only be "wrong" against an answer that is assumed right. This section says what that is for each track and size, and where it is weak.

### The data

- **Synthetic and seeded.** Each size stacks copies ("clusters") of the 814-node graph from the original Relate proof of concept, each with its own seed (20261203 + cluster number). Seeded cross-cluster edges link the copies.
  - Code: [`graphbench/supply_chain.py`](graphbench/supply_chain.py) and [`graphbench/spark_gen.py`](graphbench/spark_gen.py), run on serverless Spark by [`jobs/generate_delta.py`](jobs/generate_delta.py) into Delta tables.
  - Sizes: 123 to 18,435 clusters, 100,506 to 15,061,762 nodes, 4.1 edges per node.
- **Same data for every tool.** The apps load a Parquet export of the Delta tables. The warehouse engines query the Delta tables directly. nodeweave's rows report the same node and edge counts at every size.

### Retrieval: expected answers

- **How they were computed.** The build job ([`jobs/build_rl.py`](jobs/build_rl.py) and [`graphbench/reference.py`](graphbench/reference.py)) runs on its own serverless driver.
  - It runs each Cypher query from [`benchmarks/spec.yaml`](benchmarks/spec.yaml) on Relate and stores the answer as `expected.json`.
  - It then runs NetworkX's hand-written version of each query ([`networkx_engine.py`](graphbench/adapters/networkx_engine.py)) and records whether the two agree.
- **The independent check.** From 100k to 2M, Relate and NetworkX agree on all 7 queries at every size (35 of 35 comparisons). These are two unrelated implementations: a Cypher engine and hand-written Python.
- **What "correct" means.** Implemented in [`graphbench/normalize.py`](graphbench/normalize.py).
  - Each returned row is reduced to the query's key columns, as listed in the spec. A node is reduced to its `id`.
  - The rows are compared with the expected answer as a multiset, by a SHA-256 hash of the sorted key tuples.
  - Row order is not compared. Ordered queries with `LIMIT` sort on unique keys, so the set of rows they return is deterministic. q2 needed an `id` tiebreak for this.

**Coverage by size.** "Light set" means q3 is skipped above 2.5M nodes because it is too slow.

| Sizes | Expected answers | Independent check |
|---|---|---|
| 100k to 2M | All 7 queries, from Relate | NetworkX agrees on every query |
| 3M, 4M | 5 queries, from Relate (light set, and q2 failed on Relate's 256 MB per-value limit) | No NetworkX run (the build skips it above 3M nodes). prograph matches all 5 and gsql2rsql matches 4, both computed in SQL. |
| 5M | None (the `.rl` build ran out of memory) | NetworkX's answers are compared with prograph's (6 queries agree). This is two engines agreeing, not a reference. |
| 7M to 15M | None | gsql2rsql and prograph return the same answer for q1, q3, q4, q6 and q7. q2 has prograph only (unverified). |
| All sizes, q5 | q5 follows only `MADE_AT` edges, which never cross clusters | Its answer is the same 385 rows at every size (same hash from 100k to 15M). This judges q5 above 4M. |

### Analysis: reference per algorithm

The rules are in [`benchmarks/analysis_spec.yaml`](benchmarks/analysis_spec.yaml) and the code in [`graphbench/analysis/verify.py`](graphbench/analysis/verify.py). Each engine reports a summary per algorithm, and the summaries are compared:

| Algorithm | Compared on | Tolerance |
|---|---|---|
| PageRank | Top 20 nodes by score | At least 85% overlap and rank correlation of at least 0.95. Scores must also be within 0.001, but scores are about 0.00005, so that rule never binds. |
| Connected components | Component count and size histogram | Exact |
| Louvain | Modularity and community count; labels are not compared because they are not deterministic | Modularity within 0.05; count within 50% (at least 5) |
| BFS | Reachable nodes, maximum distance and distance histogram for each of 5 fixed sources | Exact |
| Triangle count | Total, maximum per node, nodes with triangles | Exact |
| Clustering coefficient | Average and number of nonzero nodes | Average within 1e-9; count exact |

| Sizes | Reference | Basis | What it proves |
|---|---|---|---|
| 100k to 1M | NetworkX run once by a separate job ([`jobs/analysis_reference.py`](jobs/analysis_reference.py)) | `networkx_reference` | For NetworkX in the app, only repeatability: the reference runs the same code. For nodeweave at 100k it is independent (6 of 6 agree). |
| 1.5M to 5M | Spark SQL triangle count and components on the Delta tables ([`jobs/analysis_sparksql_reference.py`](jobs/analysis_sparksql_reference.py)) | `spark_sql_crosscheck` | Independent, but only for triangles and components (33 NetworkX rows) |
| 400k to 15M, nodeweave | Run by nodeweave's own benchmark job (not in this repo): Spark SQL triangle count; a shortest-path certificate for BFS (every edge consistent with the distances, every reached node has a neighbor one hop closer); invariants only for components | `spark_sql_crosscheck` or `unverified` | BFS is independently certified at every size. Triangles and clustering are checked (both zero). Components, PageRank and Louvain are unverified. |
| 100k to 5M | nodeweave against NetworkX, computed here by [`graphbench/summarize.py`](graphbench/summarize.py) with the rules above | Agreement | Two independent engines agree in all 47 comparisons. This includes BFS, so NetworkX's BFS matches nodeweave's certified answer. |

**The data property that weakens checks.** Every size has **zero triangles** and **one connected component** holding every node. So the triangle-count, clustering-coefficient and component checks confirm a trivial answer. They would catch a crash or a gross error, but not a subtle one.

**What remains unverified.**
- NetworkX PageRank, Louvain, BFS and clustering from 1.5M to 5M: 63 rows. Each agrees with nodeweave.
- nodeweave PageRank, Louvain and components from 7M to 15M: no second engine ran there.
- Retrieval: q2 at 3M to 15M, and every query except q5 at 7M to 15M, rest only on engines agreeing.

### What "wrong" means, and the status words

**Wrong** means the tool reported success and returned an answer that differs from the source of truth for that row: a different result hash for retrieval, or outside the tolerance for analysis. A loud failure is not "wrong". In the whole benchmark, only one answer is wrong: gsql2rsql's q5, at every size.

| Status | Meaning |
|---|---|
| ok | Completed, and matched its source of truth (tables mark the basis when it is not the reference answer) |
| ok (unverified) | Completed, but no source of truth exists at that size |
| **wrong** | Reported success, but the answer differs from the source of truth |
| error, translate error | Failed loudly: an exception, or Cypher that could not be translated to SQL |
| timeout | The algorithm's own time limit fired |
| OOM, OOM (inferred) | Ran out of memory. Inferred: the process stalled at 99% of the memory limit (see [Caveats](#caveats)) |
| not run (OOM) | Not attempted: a smaller size already ran out of memory, or the projected memory exceeds the largest app or build driver |
| not conclusive | Stopped by a harness setting, not by the tool, and not rerun. It proves no limit. |

## Results: retrieval

**Answer:**
- In-app engines answer local queries in milliseconds, against 0.4 s or more on a warehouse, but stop at 4M (Relate) to 5M (NetworkX) nodes.
- The SQL translators ran every size to 15M on a Small warehouse with no failures.
- prograph was correct everywhere it could be checked but is slow on path queries. gsql2rsql is fast but returns a wrong answer for unbounded paths and cannot translate one query.

Times are warm medians: the median of the repeat runs after the first. Apps are shown at XLARGE (app size barely changes speed); warehouses at Small.

| Tool | Sizes tested | Largest size with all 7 queries checked and correct | Wrong answers | Point lookup (q6), 1M | Bounded path (q4), 1M | Three-hop sorted (q3), 1M | q6 / q4 at its largest size | What stops it |
|---|---|---|---|---|---|---|---|---|
| Relate | 100k to 4M | 2M | none | 0.2 ms | 157 ms | 95.5 s | 4M: 0.2 ms / 186 ms | The `.rl` build runs out of memory at 5M on serverless. 4M does not open on MEDIUM. |
| NetworkX | 100k to 5M | 2M | none | 0.1 ms | 10 ms | 2.1 ms | 5M: 0.1 ms / 14 ms | App memory: about 7 GB per million nodes, 47.7 of 48 GB at 5M on XLARGE |
| gsql2rsql | 100k to 15M | never: q5 is wrong and q2 does not translate | q5 at every size (42 of 385 rows) | 690 ms | 2.7 s | 1.0 s | 15M: 1.7 s / 3.7 s | No limit reached. Time grows slowly. |
| prograph | 100k to 15M | 2M (every checked answer correct to 4M) | none | 607 ms | 27.2 s | 1.0 s | 15M: 2.0 s / 129 s (50 s on Medium) | No limit reached. Path queries are slow. |

At 3M and 4M, reference answers cover 5 of the 7 queries. Every checked answer from Relate, NetworkX and prograph at those sizes is correct.

**How they stacked up.**
- **Speed on local queries.** The in-app engines answer point lookups in under a millisecond, and bounded paths in 8 to 14 ms (NetworkX) or 150 to 210 ms (Relate). A warehouse query never costs less than about 0.4 s.
- **Relate's weak spot is whole-graph sorting.** The ordered three-hop query takes 95 s at 1M, against about 1 s on either warehouse.
- **Scale.** The apps hit a wall: Relate because its file cannot be built past 4M on serverless, NetworkX because it fills the 48 GB XLARGE app at 5M. The translators slowed down gradually and never failed.
- **gsql2rsql vs prograph.** gsql2rsql is 10 to 35 times faster on the bounded path query: q4 takes 2.7 s against 27 s at 1M, and 3.7 s against 129 s at 15M. But it silently caps unbounded paths at 10 hops and fails to translate q2. prograph returned the right answer every time one could be checked.

![Retrieval at 1M nodes](images/retrieval-1m.png)

Every query at every size: [`results/SUMMARY.md`](results/SUMMARY.md#query-track). The charts [`latency-by-size.png`](images/latency-by-size.png) and [`warehouse-latency-by-size.png`](images/warehouse-latency-by-size.png) show time against size.

## Results: analysis

**Answer:**
- NetworkX in an XLARGE app is fastest on components, BFS and (from 3M) PageRank, but runs out of memory above 5M.
- nodeweave on serverless Spark is faster on Louvain, triangle count and clustering coefficient from 400k nodes up. It ran all six algorithms at 15M nodes, which no app size can hold for NetworkX.
- The two engines agree in all 47 comparisons from 100k to 5M.

NetworkX times are warm medians in the app. nodeweave times are one cold run, including Spark planning and checkpoint writes.

| Algorithm | NetworkX, 1M | nodeweave, 1M | NetworkX, 5M (its largest) | nodeweave, 5M | nodeweave, 15M | Engines agree, 100k to 5M |
|---|---|---|---|---|---|---|
| PageRank | 17.1 s | 13.5 s | 95.4 s | 249.2 s | 207.4 s | yes, all 8 sizes |
| Connected components | 2.6 s | 24.7 s | 16.4 s | 146.7 s | 267.4 s | yes, all 8 |
| Louvain | 264.1 s | 65.7 s | 1,592.5 s | 161.8 s | 747.5 s | yes, 7 (no NetworkX result at 4M) |
| BFS shortest paths | 4.9 s | 100.2 s | 30.3 s | 176.5 s | 235.9 s | yes, all 8 |
| Triangle count | 14.2 s | 8.4 s | 87.3 s | 38.8 s | 47.1 s | yes, all 8 |
| Clustering coefficient | 35.5 s | 8.1 s | 185.3 s | 51.6 s | 167.7 s | yes, all 8 |

**Where each stops.**
- **NetworkX** completes all six algorithms up to 1.5M on MEDIUM, 2M on LARGE and 5M on XLARGE (where Louvain at 4M is not conclusive). It was not run above 5M: at about 5 GB per million nodes at peak (26 GB at 5M), 15M would need about 75 to 80 GB, against 48 GB on XLARGE.
- **nodeweave** completed every algorithm at every size to 15M (62M edges). Each run took 47 s to 12.5 minutes, and its driver process stayed at about 3 GB or less. It hit no limit.

**nodeweave behaviors to know about.** These come from a separate review of the library. None affects these results, because this data has no self-loops, NULL IDs or dangling edges, and its longest shortest path is 23 hops.
- Shortest paths silently treat nodes more than 100 hops away as unreachable. There is no warning and no parameter to change the cap.
- Clustering coefficient (and node similarity) do not drop self-loops, so a self-loop creates false triangles.
- NULL IDs, dangling edges and missing or NULL weights are handled differently by the in-driver fast path and the distributed path, so results can depend on graph size. Input validation is optional and does not check NULL or duplicate IDs.
- Its execution path changes with size: PageRank, components and Louvain run in the driver up to 2M nodes (8.3M edges) and as distributed Spark from 3M (12.4M edges). PageRank goes from 25 s at 2M to 215 s at 3M.

![Analysis time by size](images/analysis-by-size.png)

Every algorithm at every size, and the agreement table: [`results/SUMMARY.md`](results/SUMMARY.md#analysis-track).

## Where each tool tops out

Largest graph where every setup and query row is ok, per Databricks App size. "Not conclusive" cells were stopped by a harness setting and not rerun ([details](docs/details.md#reported-status)).

| Tool, track | MEDIUM (8 GB) | LARGE (12 GB) | XLARGE (48 GB) |
|---|---|---|---|
| Relate, retrieval | 2M (3M not conclusive; fails at 4M) | 2M (3M and 4M not conclusive) | 2M (3M and 4M not conclusive) |
| NetworkX, retrieval | 1.5M (fails at 2M) | 2M (fails at 3M) | 5M (largest tried) |
| NetworkX, analysis | 1.5M (fails at 2M) | 2M (fails at 3M) | 5M (4M Louvain not conclusive) |

Outside the apps:
- **gsql2rsql and prograph** (Small SQL warehouse) and **nodeweave** (serverless Spark) had no failure up to 15M, the largest size tried.
- **Relate** was never tried past 4M, because its `.rl` file could not be built at 5M on serverless.

![Largest graph per app size](images/app-size-ceiling.png)

## Caveats

- **Weak checks.** With zero triangles and one component at every size, the triangle, clustering and component checks confirm trivial answers.
- **Unverified rows.**
  - 63 NetworkX analysis rows (1.5M to 5M) have no reference; each agrees with nodeweave.
  - nodeweave's PageRank, Louvain and components from 7M to 15M have no second engine.
  - Retrieval answers from 5M to 15M rest on two translators agreeing (q5 excepted).
- **Self-referential parts.** Relate's in-app answers are compared with a reference that Relate also produced; NetworkX's agreement is what makes it a check. NetworkX's analysis reference is NetworkX.
- **Inferred out of memory.** 63 app rows that the stall guard recorded as timeouts are reported as OOM (inferred). Memory was at 99.1 to 99.4% of the limit before each stall. The raw status is kept in every row.
- **Harness-limited cells.** Six cells are "not conclusive": Relate q2 at 3M and 4M (five app cells, Relate's default 256 MB per-value limit) and XLARGE Louvain at 4M (900 s time limit). None was rerun.
- **Single-run timing.**
  - App and warehouse medians come from 1 to 3 warm runs in one session.
  - nodeweave is one cold run per algorithm.
  - Run-to-run noise was not measured.
- **Shared serverless warehouses.** Warehouse times depend on serverless capacity that the benchmark does not control, though one client sent one query at a time to a one-cluster warehouse. One sign of noise: at 10M, gsql2rsql's q3 took 4.9 s on Medium and 3.3 s on Small.
- **Different clients.** App times are measured inside the app process. Warehouse times are measured from a serverless job in the same workspace, so they include the network round trip.

## How it was run

Everything ran in Databricks:
- A serverless job generated each size into Delta tables.
- A second job built the Parquet files, Relate's `.rl` file and the reference answers into a Unity Catalog volume.
- Three copies of a runner app (MEDIUM, LARGE, XLARGE) loaded those files and ran Relate and NetworkX. An orchestration job started them through trigger files, because jobs cannot call app APIs.
- A job ran gsql2rsql and prograph against serverless SQL warehouses. A separate job, not in this repo, ran nodeweave on serverless Spark.
- Every result row went to Delta. [`scripts/export_final_results.py`](scripts/export_final_results.py) scrubbed and exported them to `results/runs/`, and every table and chart here is generated from those files.

```mermaid
flowchart LR
  G["Generate job"] --> D[("Delta tables")]
  D --> B["Build job"] --> V[("Volume: Parquet, .rl, reference answers")]
  V --> A["Runner apps<br/>Relate, NetworkX"]
  D --> W["Warehouse job<br/>gsql2rsql, prograph"]
  D --> N["nodeweave job"]
  A --> R[("Delta results")]
  W --> R
  N --> R
  R --> F["results/runs/*.jsonl"]
```

- **Architecture, reproduce, results format, cleanup:** [docs/architecture.md](docs/architecture.md) (sections [Reproduce](docs/architecture.md#reproduce) and [Cleanup](docs/architecture.md#cleanup))
- **Method, memory model, known issues, lessons, which option when:** [docs/details.md](docs/details.md)
- **Every table:** [results/SUMMARY.md](results/SUMMARY.md)
- **Original laptop benchmark** (this repo was seeded from [chris-messer/relate-vs-networkx-benchmarks](https://github.com/chris-messer/relate-vs-networkx-benchmarks)): [laptop_baseline/README.md](laptop_baseline/README.md)
