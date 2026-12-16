# Graph on Databricks benchmarks

> Seeded from [chris-messer/relate-vs-networkx-benchmarks](https://github.com/chris-messer/relate-vs-networkx-benchmarks), with its history preserved. The original laptop benchmark lives on in [`laptop_baseline/`](laptop_baseline/README.md).

**TL;DR.** This repo benchmarks ways to run graph queries and graph algorithms on Databricks data, at sizes from 100k to 15M nodes. Two families answer Cypher queries. The first holds the whole graph in the memory of a Databricks App: [Relate](https://github.com/relatedb/relate), an embedded Cypher database, plus [NetworkX](https://networkx.org) as a hand-coded baseline. The second translates Cypher to SQL and runs it on a serverless SQL warehouse over Delta tables: [gsql2rsql](https://pypi.org/project/gsql2rsql/) and [prograph](https://gitlab.com/briceg/prograph). A second track runs six whole-graph algorithms with NetworkX inside the app. Every engine uses the same seeded supply-chain graph, and every answer is checked against a reference where one exists.

What the numbers say:

- **App memory decides how big a graph an in-app engine can hold.** Every setup and query row is ok up to these sizes:

  | Engine, track | MEDIUM (8 GB) | LARGE (12 GB, not 16) | XLARGE (48 GB) |
  |---|---|---|---|
  | Relate, query | 2M (3M not conclusive; fails at 4M) | 2M (3M and 4M not conclusive) | 2M (3M and 4M not conclusive) |
  | NetworkX, query | 1.5M (fails at 2M) | 2M (fails at 3M) | 5M (largest tried) |
  | NetworkX, analysis | 1.5M (fails at 2M) | 2M (fails at 3M) | 5M (4M Louvain not conclusive) |

  "Not conclusive" means a harness setting stopped one query and the cell was not rerun, so the run proves no limit there (see [Reported status](#reported-status)). Relate could not go past 4M because its `.rl` file could not be built on serverless at 5M and above.
- **Relate is the fastest Cypher engine for local traversals.** Point lookups take under a millisecond and the bounded path query about 0.2 s at every size up to 4M. Queries that sort the whole graph are slow: the ordered three-hop query takes 100 s at 1M and 190 s at 2M.
- **The warehouse translators have no memory ceiling.** Both ran every size up to 15M nodes on a Small serverless warehouse. They pay at least about 0.4 to 0.6 s per query even at 100k, and their time grows slowly with data.
  - **gsql2rsql** is the faster translator on path queries (3.7 s at 15M), but it returns a wrong answer for unbounded paths at every size (10-hop cap), and one query does not translate.
  - **prograph** answered every query correctly wherever a reference exists (up to 4M), but its path queries are slow: 57 s at 5M and 129 s at 15M on Small, 50 s on Medium.
- **NetworkX is the fastest on most queries**, because each query is hand-written Python, not Cypher. It needs about twice Relate's memory: about 7 GB per million nodes after opening the graph, against about 3.1 GB for Relate.

## Contents

- [What is compared and why](#what-is-compared-and-why)
- [Architecture](#architecture)
- [Engines](#engines)
- [Datasets](#datasets)
- [Queries and correctness](#queries-and-correctness)
- [How it is measured](#how-it-is-measured)
- [Reported status](#reported-status)
- [Query track: in-app engines by app size](#query-track-in-app-engines-by-app-size)
- [Query track: SQL translators up to 15M nodes](#query-track-sql-translators-up-to-15m-nodes)
- [Analysis track: NetworkX in the app](#analysis-track-networkx-in-the-app)
- [Not run: out of memory](#not-run-out-of-memory)
- [Memory per million nodes](#memory-per-million-nodes)
- [Correctness findings](#correctness-findings)
- [Limitations and lessons](#limitations-and-lessons)
- [Which option when](#which-option-when)
- [How to run](#how-to-run)
- [How to add an engine](#how-to-add-an-engine)
- [Results format (for the showcase app)](#results-format-for-the-showcase-app)
- [Repo layout](#repo-layout)
- [Scratch resources and cleanup](#scratch-resources-and-cleanup)
- [Laptop baseline: Relate vs NetworkX (laptop only)](#laptop-baseline-relate-vs-networkx-laptop-only)

## What is compared and why

A Databricks customer with graph-shaped data in Delta (suppliers, parts, plants, products, customers) wants to ask graph questions in Cypher. Two architectures can answer them on the platform:

1. **In-memory engine inside a Databricks App.** Export the graph to a file, load it into the app process, and answer queries from RAM. This is fast and interactive, but bounded by app memory, and the file must be rebuilt when Delta changes.
2. **Cypher-to-SQL on a SQL warehouse.** Translate each Cypher query to Databricks SQL, using recursive CTEs for variable-length paths, and run it where the data already lives. There is no copy and no memory ceiling, but every query pays warehouse latency, and correctness depends on the translator.

The benchmark measures both on the same graph and queries, checks every answer, and records failures and wrong answers as results instead of dropping them.

## Architecture

Everything runs in Databricks. A laptop only deploys the bundle and reads the results.

1. **Datasets in Delta.** A serverless job (`graph-bench-generate-delta`, [`jobs/generate_delta.py`](jobs/generate_delta.py)) generates each size on Spark into typed Delta tables `spark_nodes_<size>` and `spark_edges_<size>`.
2. **`.rl` build to a volume.** A second serverless job (`graph-bench-build-rl`, [`jobs/build_rl.py`](jobs/build_rl.py)) reads one size's Delta tables and writes Parquet, the Relate `.rl` store, the reference answers (`expected.json`) and a manifest to the volume. One size per run, on its own driver: builds never share a driver.
3. **One app per compute size.** Three copies of the benchmark runner app ([`app/main.py`](app/main.py)) run at MEDIUM, LARGE and XLARGE (`graph-bench-runner`, `graph-bench-runner-large`, `graph-bench-runner-xl`). Each app loads the dataset files from the volume and runs the ladder ([`graphbench/app_ladder.py`](graphbench/app_ladder.py)): each (engine, size) pair in its own child process, smallest size first.
4. **Orchestration by a job.** `graph-bench-app-runs` ([`jobs/app_runs.py`](jobs/app_runs.py)) has one serverless task per app. Each task starts and deploys its app, starts the ladder, polls it and stops the app.
5. **Trigger-file pattern.** A job task cannot call an app's API directly: the job's runtime credential is refused with 401. So the task writes a trigger file to the volume (`app_runs/triggers/<app>.json`), the app polls for it and starts the ladder, and the app reports progress and status back through files in the volume.
6. **Results in Delta, written by the app.** The app writes every result row to the Delta table `app_bench_results` (a MERGE per row through the app's SQL warehouse resource), plus a JSON Lines copy in the volume. The view `app_bench_results_final` adds the [reported status](#reported-status).
7. **Warehouse engines from a job.** gsql2rsql and prograph run from a serverless job ([`jobs/warehouse_bench.py`](jobs/warehouse_bench.py)) against a Small serverless warehouse for every size, and a Medium one for 10M and 15M. Rows go to `warehouse_bench_results`.
8. **Export.** [`scripts/export_final_results.py`](scripts/export_final_results.py) reads both tables, scrubs workspace identifiers, validates each row against the schema and writes `results/runs/*.jsonl`. The tables and charts here are generated from those files.

## Engines

| Engine | Adapter(s) | Version | License | Maturity | Runs in |
|---|---|---|---|---|---|
| [Relate](https://github.com/relatedb/relate) | `relate_databricks_app` | relate-db 1.5.0 | Apache-2.0 | PyPI status "Alpha". Native embedded engine; read-only `.rl` store, single process. | App process |
| [NetworkX](https://networkx.org) | `networkx_databricks_app`, `networkx_analysis_databricks_app` | 3.3 | BSD-3-Clause | Production/Stable. No query language: each query is hand-written Python in [`networkx_engine.py`](graphbench/adapters/networkx_engine.py); algorithms in [`graphbench/analysis/`](graphbench/analysis/). | App process |
| [gsql2rsql](https://pypi.org/project/gsql2rsql/) | `gsql2rsql_warehouse` | 0.12.2 | MIT | PyPI status "Alpha", single author. openCypher to Databricks SQL with recursive CTEs. | Serverless SQL warehouse |
| [prograph](https://gitlab.com/briceg/prograph) | `prograph_warehouse` | 1.5.0 | Apache-2.0 | PyPI status "Beta", one maintainer, frequent releases. Multi-backend graph query engine; Databricks backend driven by a YAML mapping. | Serverless SQL warehouse |

Notes:

- prograph declares `Requires-Python >=3.12` and needs a newer pyarrow than serverless jobs ship. The job installs prograph and pyarrow into a private folder and runs each prograph query in a child process (see [`prograph_warehouse.py`](graphbench/adapters/prograph_warehouse.py)). It works, but it is unsupported by the package.
- The NetworkX column is what you get by coding each query by hand. It is not a query engine. Hand-written code can exploit the query: for example, q3 walks suppliers in sorted order and stops at 300 rows, which Relate's planner does not do. Read NetworkX as a lower bound, not as a peer.
- Warehouses: serverless PRO, current channel, one cluster, result cache off. Small for every size, Medium for 10M and 15M. These descriptors are recorded on every row under `compute`.

## Datasets

All datasets come from one seeded generator, [`graphbench/supply_chain.py`](graphbench/supply_chain.py), the generator of the original Relate proof of concept. It builds one "cluster" of 814 nodes and 3,226 edges over 6 labels (Supplier, Part, Product, Plant, DistributionCenter, Customer) and 7 relationship types. Larger datasets stack K clusters (seed + c, ID suffix `.kNNNN`), joined by cross-cluster `ORDERS` (20% of customers), `SUPPLIES` (10% of parts) and `SHIPS_TO` (one per plant) edges. `MADE_AT` never crosses clusters, so the unbounded path query q5 returns the same 385 rows at every scale, which makes it a clean probe for path-depth bugs.

| Dataset | Nodes | Edges | `.rl` and reference answers | Used by |
|---|---|---|---|---|
| `s100k` | 100,506 | 415,481 | yes | all engines |
| `s400k` | 401,156 | 1,657,886 | yes | all engines |
| `s1m` | 1,004,173 | 4,149,619 | yes | all engines |
| `s1500k` | 1,506,656 | 6,225,557 | yes | all engines |
| `s2m` | 2,008,348 | 8,297,535 | yes | all engines |
| `s3m` | 3,012,392 | 12,444,041 | yes (light query set) | all engines |
| `s4m` | 4,016,409 | 16,592,039 | yes (light query set) | all engines |
| `s5m` | 5,020,524 | 20,739,473 | no `.rl` (build ran out of memory); answers from prograph | NetworkX, translators |
| `s7m` | 7,028,790 | 29,038,411 | no | translators |
| `s10m` | 10,041,240 | 41,483,579 | no | translators |
| `s15m` | 15,061,762 | 62,223,667 | no | translators |

**Why typed, wide, sparse columns instead of a JSON properties column.** Node and edge properties are real typed columns: `spark_nodes_<ds>(id, label, name, country, tier, risk_score, critical, ...)` and `spark_edges_<ds>(src, dst, type, units_ytd, transit_days, ...)`, NULL where a property does not apply. gsql2rsql binds Cypher properties to columns only; prograph returns NULL with no error for a property missing from its mapping, which is a silent wrong answer; and typed columns give the warehouse statistics and file pruning.

## Queries and correctness

The query set is versioned in [`benchmarks/spec.yaml`](benchmarks/spec.yaml) (`spec_version: "1.0"`). Each query has Cypher text, a category, and a result key used for correctness. NetworkX equivalents are in [`networkx_engine.py`](graphbench/adapters/networkx_engine.py).

| Id | What it asks | Category | Rows (100k / 1M) |
|---|---|---|---|
| `q1_one_hop` | First 300 supplier→part pairs, ordered | fixed hop, global sort | 300 / 300 |
| `q2_topk_then_match` | Top 10 customers by units ordered, then their products | aggregate, then match | 78 / 79 |
| `q3_three_hop` | First 300 supplier→part→product←customer chains, ordered | fixed hop, global sort | 300 / 300 |
| `q4_vlp_bounded` | Parts reachable from plant PLT-01 in 1 to 4 hops, any type and direction | variable-length, bounded | 1,161 / 1,221 |
| `q5_vlp_unbounded` | Nodes reachable over `MADE_AT*`, with hop count | variable-length, unbounded | 385 / 385 |
| `q6_point_two_hop` | Suppliers of parts used in product PRD-001 | point lookup | 19 / 19 |
| `q7_single_sourced_critical` | Critical parts with exactly one supplier | filter, aggregate | 624 / 6,392 |

**Reference answers.** The build job runs every query on Relate and NetworkX and writes `expected.json`; the two agree wherever both ran. Above 2.5M nodes the reference covers the light query set (q3 excluded, see below). At 3M and 4M the q2 reference is missing, because Relate's build hit the same per-value limit as the app (see [Reported status](#reported-status)). At 5M, where no `.rl` could be built, NetworkX is checked against prograph's warehouse answer (`checked against prograph`). At 7M and above there is no reference.

**Checking.** Each engine's rows are reduced to key tuples defined per query in the spec, and compared with the reference as a multiset. Every ok row gets `correct` and a `correctness_flag` (`correct`, `silent_wrong_answer`, `unverified`, or the prograph cross-check flags), and a `correctness_basis` that says what it was checked against.

## How it is measured

- **Clients.** In-app engines are timed inside the app process. Warehouse engines are timed from a serverless job task in the same workspace.
- **Ladder.** Each app climbs the sizes from 100k. Up to 1.2M nodes each query runs 4 times, up to 2.5M twice, and above 2.5M the light set (all queries but q3) runs twice. Run 0 is `cold` and the rest are `warm`; tables report the median of the warm runs. After the queries, the engine loads a second copy of the graph while the first is still open, then swaps (`phase: reload`), as a live refresh would.
- **Analysis track.** Six algorithms, twice each up to 2.5M nodes and once above. Per-algorithm time limits are 600 to 900 s below 5M nodes and 900 to 2,400 s from 5M ([`benchmarks/analysis_spec.yaml`](benchmarks/analysis_spec.yaml)).
- **Warehouse runs.** 4 runs per query up to 400k nodes, 3 up to 1.2M, 2 above; 600 s statement timeout; `SET use_cached_result = false`. `engine_ms` is the warehouse's own `total_time_ms` from query history.
- **Isolation and the stall guard.** Each (engine, size) pair runs in its own child process. A stall guard kills a child that prints nothing for 600 s (queries) or the algorithm limit plus 120 s (analysis), and records `timeout`. The memory watchdog was off; a child that exhausts the container takes the app down, and the next start records `oom` for that pair.
- **Climbing stops** at the first `oom` in setup or a query, and larger sizes are recorded as `not_run_oom`.

## Reported status

The raw rows in `app_bench_results` are kept unchanged. The view `app_bench_results_final`, and the `reported_status` and `reported_reason` fields of the exported rows, report three corrections. Tables and charts in this README use the reported status.

- **Stall-guard timeouts at 95% or more of the memory limit are reported as `oom`, inferred.** All 63 such rows (setup, queries, reloads and algorithms) had memory at 95 to 99% of the container limit before the stall (observed: 99.1 to 99.4%): the process was thrashing at the memory limit, not computing slowly. This is an inference from memory readings, not an observed kill. Shown as "OOM (inferred)".
- **Relate q2 at 3M and 4M is `harness_limited`.** Relate refuses to build a single value larger than its per-value safety limit, which defaults to 256 MB (`RELATE_EXPRESSION_MEMORY_LIMIT`). q2 needs 368 MB at 3M. The harness left the default, and the cell was not rerun with a raised limit, so these cells are **not conclusive**: they do not show that Relate cannot answer q2 at this size.
- **XLARGE Louvain at 4M is `harness_limited`.** The harness allowed 900 s below 5M nodes; Louvain needs about 1,200 s here (849 s at 3M, 1,592 s at 5M, where 2,400 s was allowed). Not rerun, so **not conclusive**.

Three algorithm timeouts were not relabelled, because the algorithm's own time limit fired, not the stall guard: Louvain and triangle count at 2M on MEDIUM, and Louvain at 3M on LARGE. All three ran at 99% of the memory limit, so they are probably memory-bound too.

## Query track: in-app engines by app size

### Ceiling by app size

Largest size where every setup and query row is ok, the first size with a failure, and the in-place reload. Generated by `python -m graphbench.summarize` from the reported status. Measured cgroup limits: MEDIUM 8,192 MB, LARGE 12,288 MB (LARGE is 12 GB, not 16 GB), XLARGE 49,152 MB.

| Engine, track | App size (memory limit) | Largest fully ok | First failure (how) | Not conclusive (harness limited) | Reload: last ok / first failure | Not run from |
|---|---|---|---|---|---|---|
| Relate, query | MEDIUM (8 GB) | 2.0M | 4.0M, setup: OOM (inferred) | 3.0M | 2.0M / 3.0M | 5.0M |
| Relate, query | LARGE (12 GB) | 2.0M | none up to 4.0M | 3.0M, 4.0M | 2.0M / 3.0M | 5.0M |
| Relate, query | XLARGE (48 GB) | 2.0M | none up to 4.0M | 3.0M, 4.0M | 4.0M / none | 5.0M |
| NetworkX, query | MEDIUM (8 GB) | 1.5M | 2.0M, setup: OOM (inferred) | – | 1.0M / 1.5M | 4.0M |
| NetworkX, query | LARGE (12 GB) | 2.0M | 3.0M, setup: OOM (inferred) | – | 1.5M / 2.0M | 7.0M |
| NetworkX, query | XLARGE (48 GB) | 5.0M | none up to 5.0M | – | 5.0M / none | 7.0M |
| NetworkX, analysis | MEDIUM (8 GB) | 1.5M | 2.0M, louvain, triangle_count: timeout | – | – | 7.0M |
| NetworkX, analysis | LARGE (12 GB) | 2.0M | 3.0M, louvain: timeout | – | – | 7.0M |
| NetworkX, analysis | XLARGE (48 GB) | 5.0M | none up to 5.0M | 4.0M | – | 7.0M |

![Largest graph per app size](images/app-size-ceiling.png)

- **Relate** answered every query except q2 correctly up to 4M on all three sizes, except MEDIUM at 4M, where opening the graph ran out of memory (inferred). Its q2 cells at 3M and 4M are not conclusive. Its reload, which holds two copies, fails one size earlier on MEDIUM and LARGE.
- **NetworkX** runs out of memory while building its graph: at 2M on MEDIUM and 3M on LARGE (inferred), and at 3M on MEDIUM and 5M on LARGE where the container restarted. XLARGE holds 5M with a peak of 47.7 GB of its 48 GB.
- Relate stops at 4M on every app size because no `.rl` could be built for 5M (see [Not run](#not-run-out-of-memory)), not because of app memory.

### Query times

Warm median end-to-end time, ms unless marked s. **Bold** is a silent wrong answer. "–" means the query is not in the light set at this size (q3 above 2.5M). In-app columns are app sizes; warehouse columns are the warehouse size. Full tables for every size are in [`results/SUMMARY.md`](results/SUMMARY.md).

![Query time by graph size](images/latency-by-size.png)

#### 1M nodes

| Query | Relate (MEDIUM) | Relate (LARGE) | Relate (XLARGE) | NetworkX (MEDIUM) | NetworkX (LARGE) | NetworkX (XLARGE) | gsql2rsql (Small wh.) | prograph (Small wh.) |
|---|---|---|---|---|---|---|---|---|
| `q1_one_hop` | 2,185 | 2,012 | 2,068 | 2,428 | 2,356 | 2,367 | 607 | 1,509 |
| `q2_topk_then_match` | 7,227 | 6,605 | 6,702 | 5,313 | 4,907 | 5,116 | translate error | 2,582 |
| `q3_three_hop` | 100.8 s | 98.5 s | 95.5 s | 2.0 | 1.8 | 2.1 | 1,026 | 1,012 |
| `q4_vlp_bounded` | 179 | 147 | 157 | 9.8 | 9.0 | 10 | 2,656 | 27.2 s |
| `q5_vlp_unbounded` | 91 | 56 | 61 | 7.7 | 7.2 | 7.6 | 4,193 **wrong (42 of 385 rows)** | 36.5 s |
| `q6_point_two_hop` | 0.4 | 0.2 | 0.2 | 0.1 | 0.1 | 0.1 | 690 | 607 |
| `q7_single_sourced_critical` | 379 | 332 | 356 | 737 | 684 | 722 | 671 | 743 |

#### 4M nodes

| Query | Relate (MEDIUM) | Relate (LARGE) | Relate (XLARGE) | NetworkX (MEDIUM) | NetworkX (LARGE) | NetworkX (XLARGE) | gsql2rsql (Small wh.) | prograph (Small wh.) |
|---|---|---|---|---|---|---|---|---|
| `q1_one_hop` | OOM (inferred) | 9,761 | 9,620 | not run (OOM) | OOM (inferred) | 9,797 | 911 | 2,430 |
| `q2_topk_then_match` | OOM (inferred) | not conclusive | not conclusive | not run (OOM) | OOM (inferred) | 21.7 s (unverified) | translate error | 3,968 (unverified) |
| `q3_three_hop` | OOM (inferred) | – | – | not run (OOM) | OOM (inferred) | – | 1,577 (unverified) | 2,573 (unverified) |
| `q4_vlp_bounded` | OOM (inferred) | 185 | 186 | not run (OOM) | OOM (inferred) | 12 | 2,853 | 51.3 s |
| `q5_vlp_unbounded` | OOM (inferred) | 781 | 753 | not run (OOM) | OOM (inferred) | 7.7 | 4,431 **wrong (42 of 385 rows)** | 38.0 s |
| `q6_point_two_hop` | OOM (inferred) | 0.3 | 0.2 | not run (OOM) | OOM (inferred) | 0.1 | 902 | 891 |
| `q7_single_sourced_critical` | OOM (inferred) | 2,111 | 2,093 | not run (OOM) | OOM (inferred) | 3,099 | 1,067 | 928 |

#### 5M nodes

| Query | Relate (MEDIUM) | Relate (LARGE) | Relate (XLARGE) | NetworkX (MEDIUM) | NetworkX (LARGE) | NetworkX (XLARGE) | gsql2rsql (Small wh.) | prograph (Small wh.) |
|---|---|---|---|---|---|---|---|---|
| `q1_one_hop` | not run (OOM) | not run (OOM) | not run (OOM) | not run (OOM) | OOM | 12.9 s (checked against prograph) | 997 (unverified) | 2,764 (unverified) |
| `q2_topk_then_match` | not run (OOM) | not run (OOM) | not run (OOM) | not run (OOM) | OOM | 28.7 s (checked against prograph) | translate error | 3,867 (unverified) |
| `q3_three_hop` | not run (OOM) | not run (OOM) | not run (OOM) | not run (OOM) | OOM | – | 1,959 (unverified) | 2,688 (unverified) |
| `q4_vlp_bounded` | not run (OOM) | not run (OOM) | not run (OOM) | not run (OOM) | OOM | 14 (checked against prograph) | 2,894 (unverified) | 57.3 s (unverified) |
| `q5_vlp_unbounded` | not run (OOM) | not run (OOM) | not run (OOM) | not run (OOM) | OOM | 8.1 (checked against prograph) | 4,329 **wrong** | 54.7 s (unverified) |
| `q6_point_two_hop` | not run (OOM) | not run (OOM) | not run (OOM) | not run (OOM) | OOM | 0.1 (checked against prograph) | 906 (unverified) | 1,129 (unverified) |
| `q7_single_sourced_critical` | not run (OOM) | not run (OOM) | not run (OOM) | not run (OOM) | OOM | 4,042 (checked against prograph) | 1,210 (unverified) | 1,369 (unverified) |

<details><summary>100k, 400k, 1.5M, 2M and 3M nodes</summary>

**101k nodes**

| Query | Relate (MEDIUM) | Relate (LARGE) | Relate (XLARGE) | NetworkX (MEDIUM) | NetworkX (LARGE) | NetworkX (XLARGE) | gsql2rsql (Small wh.) | prograph (Small wh.) |
|---|---|---|---|---|---|---|---|---|
| `q1_one_hop` | 219 | 190 | 197 | 224 | 207 | 219 | 435 | 1,304 |
| `q2_topk_then_match` | 613 | 554 | 595 | 440 | 371 | 401 | translate error | 2,388 |
| `q3_three_hop` | 10.2 s | 9,660 | 9,521 | 0.7 | 0.5 | 0.6 | 645 | 587 |
| `q4_vlp_bounded` | 175 | 152 | 156 | 8.3 | 7.6 | 7.9 | 2,187 | 19.2 s |
| `q5_vlp_unbounded` | 20 | 17 | 18 | 9.2 | 6.9 | 7.2 | 3,336 **wrong (42 of 385 rows)** | 27.1 s |
| `q6_point_two_hop` | 0.3 | 0.2 | 0.2 | 0.1 | 0.1 | 0.1 | 622 | 515 |
| `q7_single_sourced_critical` | 33 | 29 | 32 | 68 | 56 | 60 | 447 | 562 |

**401k nodes**

| Query | Relate (MEDIUM) | Relate (LARGE) | Relate (XLARGE) | NetworkX (MEDIUM) | NetworkX (LARGE) | NetworkX (XLARGE) | gsql2rsql (Small wh.) | prograph (Small wh.) |
|---|---|---|---|---|---|---|---|---|
| `q1_one_hop` | 836 | 778 | 800 | 974 | 902 | 895 | 523 | 1,271 |
| `q2_topk_then_match` | 2,704 | 2,406 | 2,599 | 2,088 | 1,772 | 1,939 | translate error | 2,509 |
| `q3_three_hop` | 40.2 s | 38.7 s | 38.1 s | 1.4 | 1.0 | 1.2 | 778 | 768 |
| `q4_vlp_bounded` | 171 | 155 | 164 | 11 | 9.2 | 9.8 | 2,430 | 21.7 s |
| `q5_vlp_unbounded` | 35 | 31 | 33 | 8.7 | 7.1 | 7.4 | 3,801 **wrong (42 of 385 rows)** | 32.3 s |
| `q6_point_two_hop` | 0.3 | 0.2 | 0.2 | 0.1 | 0.1 | 0.1 | 686 | 586 |
| `q7_single_sourced_critical` | 142 | 128 | 134 | 292 | 250 | 273 | 539 | 731 |

**1.5M nodes**

| Query | Relate (MEDIUM) | Relate (LARGE) | Relate (XLARGE) | NetworkX (MEDIUM) | NetworkX (LARGE) | NetworkX (XLARGE) | gsql2rsql (Small wh.) | prograph (Small wh.) |
|---|---|---|---|---|---|---|---|---|
| `q1_one_hop` | 3,412 | 3,230 | 3,292 | 3,581 | 3,448 | 3,511 | 553 | 1,791 |
| `q2_topk_then_match` | 10.9 s | 10.1 s | 10.3 s | 7,805 | 7,457 | 7,675 | translate error | 2,854 |
| `q3_three_hop` | 150.8 s | 146.0 s | 144.1 s | 3.5 | 3.6 | 3.2 | 1,025 | 1,001 |
| `q4_vlp_bounded` | 207 | 168 | 164 | 12 | 11 | 12 | 2,684 | 32.6 s |
| `q5_vlp_unbounded` | 151 | 136 | 141 | 7.5 | 7.4 | 7.5 | 3,930 **wrong (42 of 385 rows)** | 35.6 s |
| `q6_point_two_hop` | 0.3 | 0.2 | 0.2 | 0.1 | 0.1 | 0.1 | 746 | 663 |
| `q7_single_sourced_critical` | 724 | 702 | 718 | 1,052 | 1,034 | 1,056 | 681 | 808 |

**2.0M nodes**

| Query | Relate (MEDIUM) | Relate (LARGE) | Relate (XLARGE) | NetworkX (MEDIUM) | NetworkX (LARGE) | NetworkX (XLARGE) | gsql2rsql (Small wh.) | prograph (Small wh.) |
|---|---|---|---|---|---|---|---|---|
| `q1_one_hop` | 5,000 | 4,642 | 4,744 | OOM (inferred) | 4,839 | 4,934 | 604 | 1,922 |
| `q2_topk_then_match` | 14.4 s | 13.4 s | 13.7 s | OOM (inferred) | 10.3 s | 10.6 s | translate error | 2,968 |
| `q3_three_hop` | 205.6 s | 191.6 s | 193.1 s | OOM (inferred) | 3.9 | 3.9 | 1,410 | 1,335 |
| `q4_vlp_bounded` | 201 | 176 | 185 | OOM (inferred) | 12 | 13 | 2,839 | 36.4 s |
| `q5_vlp_unbounded` | 290 | 241 | 255 | OOM (inferred) | 10 | 7.5 | 3,905 **wrong (42 of 385 rows)** | 37.2 s |
| `q6_point_two_hop` | 0.2 | 0.3 | 0.2 | OOM (inferred) | 0.1 | 0.1 | 796 | 787 |
| `q7_single_sourced_critical` | 1,052 | 952 | 988 | OOM (inferred) | 1,440 | 1,498 | 738 | 930 |

**3.0M nodes**

| Query | Relate (MEDIUM) | Relate (LARGE) | Relate (XLARGE) | NetworkX (MEDIUM) | NetworkX (LARGE) | NetworkX (XLARGE) | gsql2rsql (Small wh.) | prograph (Small wh.) |
|---|---|---|---|---|---|---|---|---|
| `q1_one_hop` | 7,611 | 7,119 | 7,199 | OOM | OOM (inferred) | 7,243 | 810 | 2,216 |
| `q2_topk_then_match` | not conclusive | not conclusive | not conclusive | OOM | OOM (inferred) | 16.0 s (unverified) | translate error | 3,363 (unverified) |
| `q3_three_hop` | – | – | – | OOM | OOM (inferred) | – | 1,460 (unverified) | 1,690 (unverified) |
| `q4_vlp_bounded` | 183 | 174 | 180 | OOM | OOM (inferred) | 14 | 3,090 | 41.1 s |
| `q5_vlp_unbounded` | 529 | 495 | 516 | OOM | OOM (inferred) | 7.6 | 4,128 **wrong (42 of 385 rows)** | 36.6 s |
| `q6_point_two_hop` | 0.3 | 0.3 | 0.6 | OOM | OOM (inferred) | 0.1 | 859 | 814 |
| `q7_single_sourced_critical` | 1,630 | 1,508 | 1,566 | OOM | OOM (inferred) | 2,230 | 804 | 953 |

</details>

Takeaways:

- App size barely changes query time: LARGE and XLARGE are usually within 10 to 15% of MEDIUM. More memory raises the ceiling, not the speed, except near the memory limit, where everything slows down (Relate q5 at 1M: 91 ms on MEDIUM, 56 ms on LARGE).
- Relate's point lookup (q6) stays under 1 ms and its bounded path query (q4) at about 0.15 to 0.2 s from 100k to 4M. Its unbounded path query (q5) grows from 20 ms to about 0.75 s, and its globally sorted queries grow with the graph: q3 takes 100 s at 1M and about 190 s at 2M.
- NetworkX's q2 answers at 3M and 4M have the same result hash as prograph's, though no reference exists there.

## Query track: SQL translators up to 15M nodes

Warm median end-to-end time from a serverless job, ms unless marked s. Small warehouse at every size, Medium at 10M and 15M. "(unverified)" means no reference answer at that size.

![Warehouse latency by size](images/warehouse-latency-by-size.png)

**gsql2rsql 0.12.2**

| Dataset | Warehouse | `q1` | `q2` | `q3` | `q4` | `q5` | `q6` | `q7` |
|---|---|---|---|---|---|---|---|---|
| 101k | Small | 435 | translate error | 645 | 2,187 | 3,336 **wrong (42 of 385 rows)** | 622 | 447 |
| 401k | Small | 523 | translate error | 778 | 2,430 | 3,801 **wrong (42 of 385 rows)** | 686 | 539 |
| 1.0M | Small | 607 | translate error | 1,026 | 2,656 | 4,193 **wrong (42 of 385 rows)** | 690 | 671 |
| 1.5M | Small | 553 | translate error | 1,025 | 2,684 | 3,930 **wrong (42 of 385 rows)** | 746 | 681 |
| 2.0M | Small | 604 | translate error | 1,410 | 2,839 | 3,905 **wrong (42 of 385 rows)** | 796 | 738 |
| 3.0M | Small | 810 | translate error | 1,460 (unverified) | 3,090 | 4,128 **wrong (42 of 385 rows)** | 859 | 804 |
| 4.0M | Small | 911 | translate error | 1,577 (unverified) | 2,853 | 4,431 **wrong (42 of 385 rows)** | 902 | 1,067 |
| 5.0M | Small | 997 (unverified) | translate error | 1,959 (unverified) | 2,894 (unverified) | 4,329 **wrong** | 906 (unverified) | 1,210 (unverified) |
| 7.0M | Small | 1,939 (unverified) | translate error | 2,291 (unverified) | 3,518 (unverified) | 6,243 **wrong** | 1,547 (unverified) | 1,427 (unverified) |
| 10.0M | Small | 2,358 (unverified) | translate error | 3,289 (unverified) | 3,805 (unverified) | 6,899 **wrong** | 1,745 (unverified) | 1,631 (unverified) |
| 10.0M | Medium | 2,069 (unverified) | translate error | 4,900 (unverified) | 3,616 (unverified) | 7,197 **wrong** | 1,471 (unverified) | 1,459 (unverified) |
| 15.1M | Small | 2,801 (unverified) | translate error | 4,067 (unverified) | 3,733 (unverified) | 7,011 **wrong** | 1,747 (unverified) | 1,891 (unverified) |
| 15.1M | Medium | 1,816 (unverified) | translate error | 2,266 (unverified) | 2,901 (unverified) | 5,291 **wrong** | 1,319 (unverified) | 1,465 (unverified) |

**prograph 1.5.0**

| Dataset | Warehouse | `q1` | `q2` | `q3` | `q4` | `q5` | `q6` | `q7` |
|---|---|---|---|---|---|---|---|---|
| 101k | Small | 1,304 | 2,388 | 587 | 19.2 s | 27.1 s | 515 | 562 |
| 401k | Small | 1,271 | 2,509 | 768 | 21.7 s | 32.3 s | 586 | 731 |
| 1.0M | Small | 1,509 | 2,582 | 1,012 | 27.2 s | 36.5 s | 607 | 743 |
| 1.5M | Small | 1,791 | 2,854 | 1,001 | 32.6 s | 35.6 s | 663 | 808 |
| 2.0M | Small | 1,922 | 2,968 | 1,335 | 36.4 s | 37.2 s | 787 | 930 |
| 3.0M | Small | 2,216 | 3,363 (unverified) | 1,690 (unverified) | 41.1 s | 36.6 s | 814 | 953 |
| 4.0M | Small | 2,430 | 3,968 (unverified) | 2,573 (unverified) | 51.3 s | 38.0 s | 891 | 928 |
| 5.0M | Small | 2,764 (unverified) | 3,867 (unverified) | 2,688 (unverified) | 57.3 s (unverified) | 54.7 s (unverified) | 1,129 (unverified) | 1,369 (unverified) |
| 7.0M | Small | 5,604 (unverified) | 8,421 (unverified) | 3,820 (unverified) | 67.8 s (unverified) | 63.5 s (unverified) | 1,295 (unverified) | 1,397 (unverified) |
| 10.0M | Small | 7,239 (unverified) | 11.0 s (unverified) | 5,334 (unverified) | 92.2 s (unverified) | 66.3 s (unverified) | 1,354 (unverified) | 1,463 (unverified) |
| 10.0M | Medium | 5,036 (unverified) | 8,081 (unverified) | 3,698 (unverified) | 41.4 s (unverified) | 46.3 s (unverified) | 1,018 (unverified) | 1,358 (unverified) |
| 15.1M | Small | 8,623 (unverified) | 11.7 s (unverified) | 7,404 (unverified) | 129.1 s (unverified) | 72.6 s (unverified) | 1,984 (unverified) | 1,687 (unverified) |
| 15.1M | Medium | 5,558 (unverified) | 8,790 (unverified) | 4,150 (unverified) | 50.3 s (unverified) | 47.0 s (unverified) | 1,056 (unverified) | 1,467 (unverified) |

- **Neither translator hit a ceiling** up to 15M nodes and 62M edges on Small, with no timeouts or errors.
- **Where there is no reference** (5M to 15M), gsql2rsql and prograph return the same answer for q1, q3, q4, q6 and q7 at every size. q5 differs because of gsql2rsql's 10-hop cap, and gsql2rsql cannot translate q2.
- **The Medium warehouse** helps the heavy queries most: at 15M, prograph's q4 drops from 129 s to 50 s and gsql2rsql's q1 from 2.8 s to 1.8 s. Light queries change little.
- **Known issues.**
  - gsql2rsql caps unbounded paths at 10 hops with no warning: q5 returns 42 of 385 rows at every size.
  - gsql2rsql fails to translate q2 (`Unresolved column reference: total_units ... bug in ColumnResolver`), a loud failure.
  - prograph returns NULL, with no error, for a property missing from its YAML mapping, so an incomplete mapping gives silent wrong answers.
  - prograph turns an untyped variable-length pattern into a union over every label and type pair: q4 is 85 KB of SQL and the slowest query here.

## Analysis track: NetworkX in the app

Six algorithms (PageRank, weakly connected components, Louvain, BFS shortest paths from fixed sources, triangle count, clustering coefficient) on an undirected simple graph built from the same Parquet files, in the same three apps. Results from a separate, private experiment are **not** included here.

**Correctness basis per row.**

- Up to 1M nodes, every algorithm is checked against a NetworkX reference built by a separate serverless job (`networkx_reference`, no marker in the tables).
- From 1.5M to 5M, triangle count and WCC are checked against an independent Spark SQL computation on the Delta tables ([`jobs/analysis_sparksql_reference.py`](jobs/analysis_sparksql_reference.py), marked "Spark SQL check"; 33 rows). It agrees with every app row. This is a weak check: at every size the answer is zero triangles and one component holding every node, which is consistent but easy to get right. The Spark SQL code was validated against the NetworkX references at 100k and 1M and on a graph with known triangles.
- **63 rows remain unverified**: PageRank, Louvain, BFS and clustering coefficient from 1.5M to 5M.

#### 1M nodes

| Algorithm | NetworkX (MEDIUM) | NetworkX (LARGE) | NetworkX (XLARGE) |
|---|---|---|---|
| `pagerank` | 16.8 s | 16.2 s | 17.1 s |
| `wcc` | 2,438 | 2,395 | 2,555 |
| `louvain` | 262.3 s | 246.6 s | 264.1 s |
| `bfs_shortest_paths` | 5,131 | 4,619 | 4,932 |
| `triangle_count` | 14.6 s | 13.6 s | 14.2 s |
| `clustering_coefficient` | 36.1 s | 35.2 s | 35.5 s |

#### 4M nodes

| Algorithm | NetworkX (MEDIUM) | NetworkX (LARGE) | NetworkX (XLARGE) |
|---|---|---|---|
| `pagerank` | OOM (inferred) | 120.2 s (unverified) | 78.4 s (unverified) |
| `wcc` | OOM (inferred) | 183.4 s (Spark SQL check) | 13.5 s (Spark SQL check) |
| `louvain` | OOM (inferred) | OOM (inferred) | not conclusive |
| `bfs_shortest_paths` | OOM (inferred) | OOM (inferred) | 27.3 s (unverified) |
| `triangle_count` | OOM (inferred) | OOM (inferred) | 81.6 s (Spark SQL check) |
| `clustering_coefficient` | OOM (inferred) | OOM (inferred) | 152.6 s (unverified) |

#### 5M nodes

| Algorithm | NetworkX (MEDIUM) | NetworkX (LARGE) | NetworkX (XLARGE) |
|---|---|---|---|
| `pagerank` | OOM (inferred) | 848.1 s (unverified) | 95.4 s (unverified) |
| `wcc` | OOM (inferred) | 365.7 s (Spark SQL check) | 16.4 s (Spark SQL check) |
| `louvain` | OOM (inferred) | OOM (inferred) | 1,592.5 s (unverified) |
| `bfs_shortest_paths` | OOM (inferred) | OOM (inferred) | 30.3 s (unverified) |
| `triangle_count` | OOM (inferred) | OOM (inferred) | 87.3 s (Spark SQL check) |
| `clustering_coefficient` | OOM (inferred) | OOM (inferred) | 185.3 s (unverified) |

<details><summary>100k, 400k, 1.5M, 2M and 3M nodes</summary>

**101k nodes**

| Algorithm | NetworkX (MEDIUM) | NetworkX (LARGE) | NetworkX (XLARGE) |
|---|---|---|---|
| `pagerank` | 1,231 | 963 | 1,117 |
| `wcc` | 210 | 157 | 196 |
| `louvain` | 20.7 s | 16.5 s | 18.6 s |
| `bfs_shortest_paths` | 337 | 291 | 340 |
| `triangle_count` | 858 | 699 | 772 |
| `clustering_coefficient` | 3,361 | 3,096 | 3,242 |

**401k nodes**

| Algorithm | NetworkX (MEDIUM) | NetworkX (LARGE) | NetworkX (XLARGE) |
|---|---|---|---|
| `pagerank` | 7,074 | 6,052 | 6,561 |
| `wcc` | 965 | 887 | 934 |
| `louvain` | 102.7 s | 85.7 s | 91.1 s |
| `bfs_shortest_paths` | 1,965 | 1,584 | 1,703 |
| `triangle_count` | 8,049 | 6,907 | 7,190 |
| `clustering_coefficient` | 14.5 s | 13.3 s | 13.7 s |

**1.5M nodes**

| Algorithm | NetworkX (MEDIUM) | NetworkX (LARGE) | NetworkX (XLARGE) |
|---|---|---|---|
| `pagerank` | 23.0 s (unverified) | 21.6 s (unverified) | 23.0 s (unverified) |
| `wcc` | 4,360 (Spark SQL check) | 3,911 (Spark SQL check) | 4,210 (Spark SQL check) |
| `louvain` | 426.6 s (unverified) | 381.6 s (unverified) | 408.2 s (unverified) |
| `bfs_shortest_paths` | 8,265 (unverified) | 7,117 (unverified) | 7,910 (unverified) |
| `triangle_count` | 22.4 s (Spark SQL check) | 19.9 s (Spark SQL check) | 21.7 s (Spark SQL check) |
| `clustering_coefficient` | 54.8 s (unverified) | 51.6 s (unverified) | 53.9 s (unverified) |

**2.0M nodes**

| Algorithm | NetworkX (MEDIUM) | NetworkX (LARGE) | NetworkX (XLARGE) |
|---|---|---|---|
| `pagerank` | 32.8 s (unverified) | 29.5 s (unverified) | 31.5 s (unverified) |
| `wcc` | 6,052 (Spark SQL check) | 5,373 (Spark SQL check) | 5,903 (Spark SQL check) |
| `louvain` | timeout | 556.3 s (unverified) | 605.2 s (unverified) |
| `bfs_shortest_paths` | 10.8 s (unverified) | 9,946 (unverified) | 10.7 s (unverified) |
| `triangle_count` | timeout | 27.3 s (Spark SQL check) | 29.4 s (Spark SQL check) |
| `clustering_coefficient` | 75.9 s (unverified) | 74.2 s (unverified) | 71.6 s (unverified) |

**3.0M nodes**

| Algorithm | NetworkX (MEDIUM) | NetworkX (LARGE) | NetworkX (XLARGE) |
|---|---|---|---|
| `pagerank` | 191.9 s (unverified) | 55.7 s (unverified) | 54.8 s (unverified) |
| `wcc` | 285.1 s (Spark SQL check) | 8,992 (Spark SQL check) | 9,086 (Spark SQL check) |
| `louvain` | OOM (inferred) | timeout | 848.7 s (unverified) |
| `bfs_shortest_paths` | OOM (inferred) | 103.5 s (unverified) | 17.3 s (unverified) |
| `triangle_count` | OOM (inferred) | 327.8 s (Spark SQL check) | 55.3 s (Spark SQL check) |
| `clustering_coefficient` | OOM (inferred) | 114.9 s (unverified) | 107.4 s (unverified) |

</details>

- Louvain dominates: 4 to 5 minutes at 1M, about 27 minutes at 5M on XLARGE.
- Near the memory limit everything slows down before it fails: on LARGE, PageRank takes 848 s at 5M against 95 s on XLARGE.
- The analysis graph is lighter than the query track's (an undirected simple graph without properties): about 2.8 GB per million nodes after loading, about 5 GB per million at peak during the algorithms.

## Not run: out of memory

- **Relate at 5M and above: the `.rl` build ran out of memory on serverless.** The build peaks at about 3.9 GB per million nodes: about 20 GB at 5M, 31 GB at 7M, 43 GB at 10M and 63 GB at 15M. A serverless job driver gives about 15.6 GB, or about 31.5 GB on the larger size. The 5M build restarted the driver twice. The workspace allows serverless compute only, so a large-memory classic cluster was not an option.
- **NetworkX at 7M and above: projected out of memory.** At about 7 GB per million nodes after opening, plus more for the queries and reload, 7M needs about 48 to 50 GB just to open, and XLARGE has 48 GB, already 47.7 GB used at 5M. Not attempted.
- **Within the ladder**, sizes above an engine's first `oom` are recorded as "not run (OOM)".

## Memory per million nodes

![Memory by size](images/memory-by-size.png)

**Measured** (setup-row peak RSS after opening the graph, on XLARGE where memory is not constrained):

| Engine | 1M | 2M | 4M | 5M | Fit, 1M to largest |
|---|---|---|---|---|---|
| Relate (open) | 3.0 GB | 6.1 GB | 12.4 GB | not built | about 3.1 GB per million nodes |
| Relate (peak with reload) | 6.0 GB | 12.2 GB | 24.9 GB | not built | about 6.2 GB per million nodes |
| NetworkX, query track (open) | 7.2 GB | 14.2 GB | 27.5 GB | 34.5 GB | about 7 GB per million nodes |
| NetworkX, analysis track (open) | 3.1 GB | 6.0 GB | 11.5 GB | 14.2 GB | about 2.8 GB per million nodes |

**Projected** (linear fit, not measured): Relate would open 5M in about 15 GB and 15M in about 47 GB, if the `.rl` files could be built, and twice that for a reload. NetworkX would need about 48 to 50 GB at 7M just to open the graph, and about 100 GB at 15M. The full setup and reload table per app size is in [`results/SUMMARY.md`](results/SUMMARY.md).

<details><summary>Setup, reload and peak memory per engine, size and app</summary>

| Engine | Dataset | Setup | Download (ms) | Open / load (ms) | Reload | Reload (ms) | Peak RSS (MB) | Memory limit (MB) |
|---|---|---|---|---|---|---|---|---|
| Relate (MEDIUM) | s100k | ok | 1,809 | 1,434 | ok | 1,615 | 762 | 8,192 |
| Relate (MEDIUM) | s400k | ok | 2,708 | 6,134 | ok | 5,818 | 2,703 | 8,192 |
| Relate (MEDIUM) | s1m | ok | 5,122 | 15.9 s | ok | 15.9 s | 6,128 | 8,192 |
| Relate (MEDIUM) | s1500k | ok | 6,274 | 25.2 s | ok | 29.5 s | 8,103 | 8,192 |
| Relate (MEDIUM) | s2m | ok | 6,640 | 36.4 s | ok | 61.8 s | 8,112 | 8,192 |
| Relate (MEDIUM) | s3m | ok | 9,534 | 147.2 s | OOM (inferred) | – | 8,129 | 8,192 |
| Relate (MEDIUM) | s4m | OOM (inferred) | – | – | OOM (inferred) | – | 8,140 | 8,192 |
| Relate (LARGE) | s100k | ok | 2,104 | 1,077 | ok | 986 | 762 | 12,288 |
| Relate (LARGE) | s400k | ok | 3,354 | 4,242 | ok | 4,422 | 2,708 | 12,288 |
| Relate (LARGE) | s1m | ok | 5,361 | 11.2 s | ok | 11.4 s | 6,135 | 12,288 |
| Relate (LARGE) | s1500k | ok | 5,979 | 17.7 s | ok | 18.4 s | 9,278 | 12,288 |
| Relate (LARGE) | s2m | ok | 7,482 | 25.5 s | ok | 27.0 s | 12,192 | 12,288 |
| Relate (LARGE) | s3m | ok | 11.0 s | 40.3 s | OOM (inferred) | – | 12,192 | 12,288 |
| Relate (LARGE) | s4m | ok | 13.4 s | 67.1 s | OOM | – | 12,209 | 12,288 |
| Relate (XLARGE) | s100k | ok | 1,966 | 909 | ok | 903 | 778 | 49,152 |
| Relate (XLARGE) | s400k | ok | 3,136 | 3,982 | ok | 3,934 | 2,723 | 49,152 |
| Relate (XLARGE) | s1m | ok | 4,960 | 10.7 s | ok | 10.6 s | 6,145 | 49,152 |
| Relate (XLARGE) | s1500k | ok | 6,371 | 17.0 s | ok | 17.1 s | 9,308 | 49,152 |
| Relate (XLARGE) | s2m | ok | 7,371 | 24.2 s | ok | 24.2 s | 12,443 | 49,152 |
| Relate (XLARGE) | s3m | ok | 10.2 s | 40.0 s | ok | 39.3 s | 18,448 | 49,152 |
| Relate (XLARGE) | s4m | ok | 12.1 s | 56.2 s | ok | 55.9 s | 25,483 | 49,152 |
| NetworkX query (MEDIUM) | s100k | ok | 929 | 5,918 | ok | 4,118 | 1,360 | 8,192 |
| NetworkX query (MEDIUM) | s400k | ok | 1,179 | 17.6 s | ok | 18.7 s | 4,671 | 8,192 |
| NetworkX query (MEDIUM) | s1m | ok | 1,709 | 43.7 s | ok | 131.1 s | 8,114 | 8,192 |
| NetworkX query (MEDIUM) | s1500k | ok | 2,524 | 120.5 s | OOM (inferred) | – | 8,117 | 8,192 |
| NetworkX query (MEDIUM) | s2m | OOM (inferred) | – | – | OOM (inferred) | – | 8,117 | 8,192 |
| NetworkX query (MEDIUM) | s3m | OOM | – | – | OOM | – | – | 8,192 |
| NetworkX query (LARGE) | s100k | ok | 1,144 | 5,322 | ok | 3,682 | 1,403 | 12,288 |
| NetworkX query (LARGE) | s400k | ok | 1,334 | 16.3 s | ok | 17.1 s | 4,756 | 12,288 |
| NetworkX query (LARGE) | s1m | ok | 1,760 | 40.3 s | ok | 43.8 s | 11,395 | 12,288 |
| NetworkX query (LARGE) | s1500k | ok | 2,450 | 61.7 s | ok | 141.4 s | 12,194 | 12,288 |
| NetworkX query (LARGE) | s2m | ok | 3,384 | 116.8 s | OOM (inferred) | – | 12,192 | 12,288 |
| NetworkX query (LARGE) | s3m | OOM (inferred) | – | – | OOM (inferred) | – | 12,194 | 12,288 |
| NetworkX query (LARGE) | s4m | OOM (inferred) | – | – | OOM (inferred) | – | 12,191 | 12,288 |
| NetworkX query (LARGE) | s5m | OOM | – | – | OOM | – | – | 12,288 |
| NetworkX query (XLARGE) | s100k | ok | 984 | 5,418 | ok | 3,784 | 1,491 | 49,152 |
| NetworkX query (XLARGE) | s400k | ok | 1,234 | 16.6 s | ok | 17.8 s | 4,862 | 49,152 |
| NetworkX query (XLARGE) | s1m | ok | 1,760 | 41.4 s | ok | 44.9 s | 11,531 | 49,152 |
| NetworkX query (XLARGE) | s1500k | ok | 2,693 | 62.3 s | ok | 69.0 s | 17,035 | 49,152 |
| NetworkX query (XLARGE) | s2m | ok | 3,334 | 88.7 s | ok | 90.1 s | 22,575 | 49,152 |
| NetworkX query (XLARGE) | s3m | ok | 4,208 | 124.6 s | ok | 138.3 s | 33,867 | 49,152 |
| NetworkX query (XLARGE) | s4m | ok | 5,406 | 176.5 s | ok | 181.7 s | 44,387 | 49,152 |
| NetworkX query (XLARGE) | s5m | ok | 6,164 | 225.7 s | ok | 261.1 s | 48,821 | 49,152 |
| NetworkX analysis (MEDIUM) | s100k | ok | – | 2,585 | – | – | 780 | 8,192 |
| NetworkX analysis (MEDIUM) | s400k | ok | – | 11.8 s | – | – | 2,441 | 8,192 |
| NetworkX analysis (MEDIUM) | s1m | ok | – | 31.2 s | – | – | 5,712 | 8,192 |
| NetworkX analysis (MEDIUM) | s1500k | ok | – | 47.4 s | – | – | 8,107 | 8,192 |
| NetworkX analysis (MEDIUM) | s2m | ok | – | 66.4 s | – | – | 8,121 | 8,192 |
| NetworkX analysis (MEDIUM) | s3m | ok | 4,119 | 109.6 s | – | – | 8,141 | 8,192 |
| NetworkX analysis (MEDIUM) | s4m | OOM (inferred) | – | – | – | – | 8,135 | 8,192 |
| NetworkX analysis (MEDIUM) | s5m | OOM (inferred) | – | – | – | – | 8,141 | 8,192 |
| NetworkX analysis (LARGE) | s100k | ok | – | 2,220 | – | – | 779 | 12,288 |
| NetworkX analysis (LARGE) | s400k | ok | – | 10.3 s | – | – | 2,446 | 12,288 |
| NetworkX analysis (LARGE) | s1m | ok | – | 29.9 s | – | – | 5,685 | 12,288 |
| NetworkX analysis (LARGE) | s1500k | ok | – | 44.3 s | – | – | 8,542 | 12,288 |
| NetworkX analysis (LARGE) | s2m | ok | – | 60.5 s | – | – | 11,209 | 12,288 |
| NetworkX analysis (LARGE) | s3m | ok | – | 100.2 s | – | – | 12,208 | 12,288 |
| NetworkX analysis (LARGE) | s4m | ok | – | 137.1 s | – | – | 12,207 | 12,288 |
| NetworkX analysis (LARGE) | s5m | ok | 6,278 | 655.0 s | – | – | 12,214 | 12,288 |
| NetworkX analysis (XLARGE) | s100k | ok | – | 2,341 | – | – | 780 | 49,152 |
| NetworkX analysis (XLARGE) | s400k | ok | – | 11.1 s | – | – | 2,446 | 49,152 |
| NetworkX analysis (XLARGE) | s1m | ok | – | 30.9 s | – | – | 5,713 | 49,152 |
| NetworkX analysis (XLARGE) | s1500k | ok | – | 45.9 s | – | – | 8,543 | 49,152 |
| NetworkX analysis (XLARGE) | s2m | ok | – | 62.9 s | – | – | 11,211 | 49,152 |
| NetworkX analysis (XLARGE) | s3m | ok | – | 98.3 s | – | – | 16,824 | 49,152 |
| NetworkX analysis (XLARGE) | s4m | ok | – | 136.3 s | – | – | 20,358 | 49,152 |
| NetworkX analysis (XLARGE) | s5m | ok | – | 176.2 s | – | – | 26,058 | 49,152 |

</details>

## Correctness findings

- **No in-app engine returned a wrong answer.** Every checked query row from Relate and NetworkX is correct, and every checked analysis row agrees with its reference.
- **gsql2rsql 0.12.2 silently truncates unbounded paths.** For `-[:MADE_AT*]-` it injects a depth limit of 10 into the recursive CTE, so q5 returns 42 of the 385 expected rows at every scale. Use explicit bounds such as `*1..N` and test the results.
- **gsql2rsql fails to translate q2** (`WITH` aggregate, `ORDER BY`, `LIMIT`, then `MATCH`). This is a loud failure, so it is safe.
- **prograph 1.5.0 answered every query correctly wherever a reference exists** (100k to 4M), and agrees with gsql2rsql on q1, q3, q4, q6 and q7 from 5M to 15M.
- **Ties matter.** The original POC's q2 sorted only by total units, so it could return different rows at the cutoff. The spec adds a tiebreak (`ORDER BY total_units DESC, c.id`) so the answer is deterministic.

## Limitations and lessons

- **The stall guard mislabelled memory exhaustion as timeouts.** A process thrashing at the memory limit stops printing, so the stall guard killed it and recorded `timeout`. Because the ladder stopped climbing only on `oom`, it kept trying larger sizes after these rows. The [reported status](#reported-status) relabels them; a better harness would classify a stall at 95% or more of the limit as out of memory and stop climbing.
- **Relate's 256 MB per-value limit.** Relate's default `RELATE_EXPRESSION_MEMORY_LIMIT` stopped q2 at 3M and 4M, in the app and in the reference build. Set it explicitly for large graphs.
- **Relate's reload doubles memory.** Loading a fresh `.rl` while the old one is open holds two copies, about 6.2 GB per million nodes, so the reload fails one size before a cold open on MEDIUM and LARGE. A live refresh needs headroom for both copies, or a restart.
- **The algorithm time limits were tight in one place.** XLARGE Louvain at 4M needed about 1,200 s against a 900 s limit.
- **Serverless only.** The workspace allows only serverless compute, so the `.rl` build is capped by the serverless driver's memory (about 15.6 or 31.5 GB). Builds in parallel tasks of one job run share one driver and all ran out of memory together. Run builds one per job run.
- **The `.rl` build is slow.** It scales at about N^1.1 and runs about 2.5 times slower per node on the serverless driver than on a laptop. The 1.5M build took about 20 minutes; the failed 5M builds ran about 73 minutes before the driver restarted.
- **Jobs cannot call apps.** A job's runtime credential gets 401 from the app API; hence the trigger-file pattern.
- **LARGE apps have 12 GB, not 16 GB.** Measured from the cgroup inside the container.
- **One run per configuration.** Warm medians come from 1 to 3 warm runs in one process, and run-to-run noise on shared serverless compute is not measured.

## Which option when

| Situation | Choose | Why |
|---|---|---|
| Interactive exploration, neighborhood and path queries, a graph up to about 2M nodes (any app size) or 4M (LARGE or XLARGE) | **Relate in a Databricks App** | Sub-millisecond point lookups and 0.2 s bounded path queries. Cypher as-is. Needs a job to rebuild the `.rl` snapshot from Delta (capped near 4M nodes on serverless), about 1 minute to download and open at 4M, and twice the memory for a live reload. Raise `RELATE_EXPRESSION_MEMORY_LIMIT` for large aggregations. |
| Graph algorithms (PageRank, communities, components) on data that fits in RAM | **NetworkX in an XLARGE app** | Up to 5M nodes on XLARGE, 1.5M on MEDIUM. Louvain is the slow one (27 minutes at 5M). |
| Data too big for app memory, or data that must stay in Delta, with a fixed and tested set of queries | **gsql2rsql on a SQL warehouse** | The faster translated path queries, no ceiling up to 15M nodes. Bound every variable-length pattern explicitly, test each query against a reference, and expect about 0.4 to 7 s per query. Alpha, single author. |
| Same, but correctness matters more than path latency, or the queries change often | **prograph on a SQL warehouse** | Correct everywhere it could be checked, but path queries take 20 s to 2 minutes. Type your variable-length patterns, map every property you query, and use a larger warehouse for big graphs. Beta, one maintainer. |
| Whole-graph analytics beyond 5M nodes | Neither family as tested here | Look at Spark-based graph processing on serverless or a cluster. This repo does not benchmark it yet; add an adapter. |

## How to run

Prerequisites: Python 3.12 locally, the Databricks CLI with a configured profile, and a workspace with Unity Catalog, serverless jobs, serverless SQL and Databricks Apps.

```bash
python3.12 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
export DATABRICKS_CONFIG_PROFILE=<your-profile>   # host and warehouse come from the profile, never from the repo
```

**1. Deploy the bundle.** The `sandbox` target creates the schema, the volume, the three jobs and the MEDIUM app; `sandbox-large` and `sandbox-xl` add the LARGE and XLARGE apps. Defaults: catalog `messer_sandbox_catalog`, schema `graph_bench`, volume `bench`; override with `--var`.

```bash
databricks bundle deploy -t sandbox -p <your-profile>
databricks bundle deploy -t sandbox-large -p <your-profile>
databricks bundle deploy -t sandbox-xl -p <your-profile>
.venv/bin/python scripts/grant_app.py   # USE SCHEMA + SELECT for each app's service principal
```

**2. Generate datasets and build the `.rl` files**, one size per job run (never several builds on one driver):

```bash
databricks bundle run graph_bench_generate -t sandbox -p <your-profile> --params dataset=s1m
databricks bundle run graph_bench_build_rl -t sandbox -p <your-profile> --params dataset=s1m
```

**3. Run the in-app ladder** on all three apps (start, deploy, run, stop):

```bash
databricks bundle run graph_bench_app_runs -t sandbox -p <your-profile> --params run_tag=my_run
```

**4. Run the warehouse engines** with [`jobs/warehouse_bench.py`](jobs/warehouse_bench.py) as a serverless job task (it is not in the bundle; see its `--help` for the warehouse, sizes and run tag). For the analysis cross-check, run [`jobs/analysis_sparksql_reference.py`](jobs/analysis_sparksql_reference.py) the same way.

**5. Export, summarize, chart and scan:**

```bash
.venv/bin/python scripts/export_final_results.py        # Delta -> results/runs/*.jsonl (scrubbed, schema-checked)
.venv/bin/python -m graphbench.summarize > results/SUMMARY.md
.venv/bin/python make_charts.py
.venv/bin/python scripts/check_public.py               # run before every push
```

`scripts/generate_datasets.py`, `scripts/app_client.py` and `graphbench.run` still work for local development and one-off runs (the previous, laptop-built method; see [`results/previous_method/`](results/previous_method/README.md)).

## How to add an engine

1. **Write an adapter.** Create `graphbench/adapters/<engine>.py` with a subclass of `Adapter` from [`base.py`](graphbench/adapters/base.py). Set `name`, `product`, `license` and `in_process`, and implement four methods:
   - `version()` returns the package version.
   - `setup(dataset)` loads or connects, and returns a dict of setup metrics.
   - `run(query)` returns a `RunResult` with rows and timings. `query` is the spec entry, with Cypher text under `cypher`.
   - `teardown()`.

   Raise `Unsupported` or `TranslateError` for loud failures. The runner records them. Optional extras:
   - `supported_queries` limits the queries that run.
   - `known_issues` attaches a note to a query's rows.
   - Set `deferred_engine_time = True` if `engine_ms` should be filled from warehouse query history, as the warehouse adapters do.
   - `compute()` describes where the engine executes, without IDs.
2. **Register it.** Add `"<name>": "graphbench.adapters.<module>:<Class>"` to `REGISTRY` in [`graphbench/adapters/__init__.py`](graphbench/adapters/__init__.py). Imports are lazy, so a missing package only breaks that engine.
3. **Add dependencies** to `requirements.txt`. The app installs them at deploy time on Python 3.11.
4. **Run it locally** with `python -m graphbench.run --engines <name> --datasets poc`. Results are checked against `expected.json` automatically. Then run it from a job or the app.
5. **Publish and chart.** Add a color and short name in `make_charts.py` (`BASE_COLORS`, `BASE_SHORT`), and an entry in `ENGINE_ORDER` in `graphbench/summarize.py`.

To add a query, append it to `benchmarks/spec.yaml` with a `key`, add a NetworkX function with the same id, and rebuild the reference answers. Bump `spec_version` if existing query semantics change.

## Results format (for the showcase app)

`results/runs/` holds the final rows, one JSON object per line, following [`benchmarks/results.schema.json`](benchmarks/results.schema.json) (JSON Schema 2020-12, `schema_version` 1.1):

| File | Contents |
|---|---|
| `app-query-{medium,large,xlarge}.jsonl` | Relate and NetworkX, query track, one file per app size |
| `app-analysis-{medium,large,xlarge}.jsonl` | NetworkX, analysis track, one file per app size |
| `warehouse-scale.jsonl` | gsql2rsql and prograph, Small warehouse for 100k to 15M, Medium for 10M and 15M |

The main fields:

| Field | Meaning |
|---|---|
| `run_id`, `timestamp` | One invocation of the runner; UTC time of the row |
| `engine`, `engine_version`, `spec_version`, `track` | Adapter name, package version, spec version, `query` or `analysis` |
| `dataset`, `scale` | Dataset name; `{clusters, nodes, edges}` |
| `phase` | `setup`, `query` or `reload` |
| `query_id`, `query_category`, `run_index`, `run_kind` | Query or algorithm id; 0 = `cold`, 1+ = `warm` |
| `status`, `error` | Raw status: `ok`, `unsupported`, `translate_error`, `error`, `timeout`, `oom`, `skipped` |
| `reported_status`, `reported_reason` | Status used in the tables (see [Reported status](#reported-status)), adding `harness_limited` and `not_run_oom` |
| `rows`, `result_hash`, `correct`, `correctness_flag`, `correctness_basis`, `correctness_detail`, `known_issue` | Answer and its check |
| `engine_ms`, `e2e_ms`, `translate_ms` | Timings (see [How it is measured](#how-it-is-measured)) |
| `peak_rss_mb`, `rss_mb` | Memory of the in-process engine |
| `compute` | Where the engine executed: `databricks_app` (with `app_compute_size`, `memory_limit_mb`, `cpu_quota`) or `sql_warehouse` (with `warehouse_size`, `serverless`, `warehouse_type`, `channel`) |
| `client` | Where `e2e_ms` was measured: `databricks_app`, `databricks_job` or `laptop` |
| `metrics` | Engine extras: SQL size, statement count, warehouse timings, download and load times, algorithm summaries |

Published files contain no workspace hosts, IDs, URLs or user names. [`graphbench/summarize.py`](graphbench/summarize.py) is the reference reader: one record per (engine and where it ran, dataset, query) with cold time, warm median, reported status and correctness, plus the ceiling table. The showcase app (not built here) can use `summarize.summarize()` as its data layer.

## Repo layout

```
benchmarks/spec.yaml               query spec (Cypher + result keys), datasets
benchmarks/analysis_spec.yaml      analysis-track algorithms, parameters, time limits, correctness rules
benchmarks/results.schema.json     JSON Schema for result rows
graphbench/                        harness: adapters/, analysis/, run.py (runner + stall guard), app_ladder.py,
                                   app_results.py (rows to Delta), reference.py, spark_gen.py, supply_chain.py,
                                   rl_build.py, warehouse.py, results.py (rows + scrubbing), summarize.py
app/main.py                        benchmark runner app (FastAPI) deployed as a Databricks App
jobs/                              serverless job scripts: generate_delta, build_rl, app_runs, warehouse_bench,
                                   analysis_reference, analysis_sparksql_reference
databricks.yml, resources/         bundle: schema, volume, jobs, app (targets sandbox, sandbox-large, sandbox-xl)
scripts/                           export_final_results, check_public, grant_app, cleanup, app_client,
                                   generate_datasets, run_ladder, publish_results, resolve_server_times
results/runs/                      final, scrubbed result rows (exported from Delta)
results/SUMMARY.md                 every table, generated by graphbench.summarize
results/previous_method/           archived rows from the first, laptop-built method (not used in tables or charts)
results/laptop_baseline/           results of the original laptop benchmark
images/                            charts; images/laptop_baseline/ for the original charts
laptop_baseline/                   original laptop benchmark scripts and write-up
make_charts.py                     regenerates all charts
```

## Scratch resources and cleanup

These resources remain in the sandbox workspace after the runs. All three apps are **stopped**.

| Resource | Contents |
|---|---|
| Schema `messer_sandbox_catalog.graph_bench` | Delta tables `spark_nodes_<size>` / `spark_edges_<size>` (100k to 15M), `app_bench_results`, the view `app_bench_results_final`, `warehouse_bench_results`, `analysis_sparksql_reference`, and older tables from the previous method |
| Volume `messer_sandbox_catalog.graph_bench.bench` | `datasets_spark/<size>/` (Parquet, `.rl`, reference answers, manifest), app run triggers and status, raw JSON Lines copies of the results |
| Apps `graph-bench-runner` (MEDIUM), `graph-bench-runner-large` (LARGE), `graph-bench-runner-xl` (XLARGE) | the benchmark runner, stopped |
| Jobs `graph-bench-generate-delta`, `graph-bench-build-rl`, `graph-bench-app-runs` | bundle-managed |
| Job `graph-bench-warehouse-scale` | created outside the bundle |
| SQL warehouse `graph-bench-medium` | Medium, serverless, auto-stop 10 minutes, used for 10M and 15M |

To remove everything:

```bash
# apps, bundle jobs and bundle files (sandbox also owns the schema and volume)
databricks bundle destroy -t sandbox-xl -p <your-profile>
databricks bundle destroy -t sandbox-large -p <your-profile>
databricks bundle destroy -t sandbox -p <your-profile>
# if the schema is not removed because it still has tables (run in a SQL editor or with the CLI):
#   DROP SCHEMA messer_sandbox_catalog.graph_bench CASCADE
# the job and warehouse created outside the bundle (look up their IDs by name first)
databricks jobs list -p <your-profile> --name graph-bench-warehouse-scale
databricks jobs delete <job-id> -p <your-profile>
databricks warehouses list -p <your-profile>
databricks warehouses delete <warehouse-id> -p <your-profile>
```

Everything in the schema and volume is regenerated deterministically by the jobs; the generator is seeded.

## Laptop baseline: Relate vs NetworkX (laptop only)

> **These are laptop results, not Databricks results.** They come from the original repo: one Apple arm64 laptop, a uniform random graph, relate-db 1.5.0 and NetworkX 3.3. The full write-up, tables and reproduction steps are in [`laptop_baseline/README.md`](laptop_baseline/README.md).

The main findings:

- **Building a graph from source data.** NetworkX builds about 6 to 7 times faster from the same Parquet file: 15 s vs 97 s at 4M edges.
- **Reopening after a restart.** Reopening a saved Relate store is about 4 times faster than rebuilding NetworkX from Parquet: 3.5 s vs 14.7 s at 4M edges.
- **Small durable updates.** Relate is cheaper: 0.3 ms per single-edge write, vs about 300 ms to re-pickle a 100k-edge NetworkX graph.
- **One-off calls from a fresh process.** A Relate CLI call costs about 263 ms, vs 657 ms for a fresh NetworkX process that loads a pickle.
- **Memory.** Both used about 5 to 6 GB at 4M edges, and neither spills to disk.

![Build and full edge scan time by graph size (laptop)](images/laptop_baseline/sweep-build-and-scan.png)
