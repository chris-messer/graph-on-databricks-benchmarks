# Details: method, memory, known issues and lessons

The [README](../README.md) has the headline results. This page has the supporting detail. Every table for every size is in [`results/SUMMARY.md`](../results/SUMMARY.md), generated from `results/runs/*.jsonl`.

- [Datasets](#datasets)
- [Retrieval queries](#retrieval-queries)
- [Analysis algorithms](#analysis-algorithms)
- [How it is measured](#how-it-is-measured)
- [Reported status](#reported-status)
- [Not run: out of memory](#not-run-out-of-memory)
- [Memory per million nodes](#memory-per-million-nodes)
- [Known issues by tool](#known-issues-by-tool)
- [Limitations and lessons](#limitations-and-lessons)
- [Which option when](#which-option-when)
- [Laptop baseline](#laptop-baseline)

## Datasets

One seeded generator. [`graphbench/supply_chain.py`](../graphbench/supply_chain.py) builds one "cluster" of 814 nodes and 3,226 edges over 6 labels (Supplier, Part, Product, Plant, DistributionCenter, Customer) and 7 relationship types: the graph of the original Relate proof of concept. [`graphbench/spark_gen.py`](../graphbench/spark_gen.py) stacks K clusters (cluster c uses seed 20261203 + c, IDs get the suffix `.kNNNN`) and adds cross-cluster `ORDERS` (20% of customers), `SUPPLIES` (10% of parts) and `SHIPS_TO` (one per plant) edges from one seeded random stream. `MADE_AT` never crosses clusters. The job [`jobs/generate_delta.py`](../jobs/generate_delta.py) runs it on serverless Spark and writes typed Delta tables `spark_nodes_<size>` and `spark_edges_<size>`.

| Dataset | Clusters | Nodes | Edges | `.rl` file and reference answers |
|---|---|---|---|---|
| `s100k` | 123 | 100,506 | 415,481 | yes |
| `s400k` | 491 | 401,156 | 1,657,886 | yes |
| `s1m` | 1,229 | 1,004,173 | 4,149,619 | yes |
| `s1500k` | 1,844 | 1,506,656 | 6,225,557 | yes |
| `s2m` | 2,458 | 2,008,348 | 8,297,535 | yes |
| `s3m` | 3,687 | 3,012,392 | 12,444,041 | yes, light query set, no q2 |
| `s4m` | 4,916 | 4,016,409 | 16,592,039 | yes, light query set, no q2 |
| `s5m` | 6,145 | 5,020,524 | 20,739,473 | no `.rl` (build ran out of memory); prograph's answers stored for comparison |
| `s7m` | 8,603 | 7,028,790 | 29,038,411 | no |
| `s10m` | 12,290 | 10,041,240 | 41,483,579 | no |
| `s15m` | 18,435 | 15,061,762 | 62,223,667 | no |

Properties are typed, wide, sparse columns (`risk_score`, `critical`, `units_ytd`, ...; NULL where they don't apply), not a JSON column. gsql2rsql binds Cypher properties to columns only, and typed columns give the warehouse statistics and file pruning.

Two properties of the data matter for correctness checks. As an undirected simple graph, every size has **zero triangles** (so the clustering coefficient is 0 everywhere) and **one connected component** holding every node. And the answer of q5 is **the same 385 rows at every size**, because it follows only `MADE_AT` edges from a cluster-0 plant.

## Retrieval queries

Versioned in [`benchmarks/spec.yaml`](../benchmarks/spec.yaml) (`spec_version: "1.1"`, including equivalent SPARQL 1.1 definitions). Each query has Cypher text, a plain-language question, SPARQL 1.1 query and expressibility rating, and a result `key` used for correctness. See [`docs/sparql-track.md`](sparql-track.md) and [`docs/sparql-feasibility.md`](sparql-feasibility.md) for the SPARQL 1.1 track and Ontop warehouse adapter. NetworkX equivalents are hand-written in [`graphbench/adapters/networkx_engine.py`](../graphbench/adapters/networkx_engine.py).

| Id | What it asks | Category | Rows (100k / 1M) |
|---|---|---|---|
| `q1_one_hop` | First 300 supplier→part pairs, ordered | fixed hop, global sort | 300 / 300 |
| `q2_topk_then_match` | Top 10 customers by units ordered, then their products | aggregate, then match | 78 / 79 |
| `q3_three_hop` | First 300 supplier→part→product←customer chains, ordered | fixed hop, global sort | 300 / 300 |
| `q4_vlp_bounded` | Parts within 1 to 4 hops of plant PLT-01, any type and direction | variable-length, bounded | 1,161 / 1,221 |
| `q5_vlp_unbounded` | Nodes reachable over `MADE_AT*` from PLT-01, with hop count | variable-length, unbounded | 385 / 385 |
| `q6_point_two_hop` | Suppliers of parts used in product PRD-001 | point lookup | 19 / 19 |
| `q7_single_sourced_critical` | Critical parts with exactly one supplier | filter, aggregate | 624 / 6,392 |

The NetworkX column is what you get by coding each query by hand. Hand-written code can exploit the query: for example, q3 walks suppliers in sorted order and stops at 300 rows, which Relate's planner does not do. Read NetworkX as a lower bound, not as a query-engine peer.

## Analysis algorithms

Defined in [`benchmarks/analysis_spec.yaml`](../benchmarks/analysis_spec.yaml): PageRank (directed, damping 0.85), weakly connected components, Louvain (resolution 1.0), BFS hop distances from 5 fixed cluster-0 sources (PLT-01, PRD-001, SUP-001, DC-01, CUS-0001), triangle count and local clustering coefficient (undirected simple graph). Each engine reports a summary per algorithm (for example component count and size histogram, modularity and community count, per-source distance histograms), and the summaries are compared, not per-node outputs.

## How it is measured

- **In-app engines (Relate, NetworkX).** Timed inside the app process. Each app climbs the sizes from 100k. Up to 1.2M nodes each query runs 4 times, up to 2.5M twice, and above 2.5M the light set (all queries but q3) runs twice. Run 0 is `cold`, the rest `warm`; tables report the median of the warm runs. After the queries the engine loads a second copy of the graph while the first is open, then swaps (`phase: reload`), as a live refresh would.
- **Analysis in the app (NetworkX).** Six algorithms, twice each up to 2.5M nodes and once above. Per-algorithm time limits: 600 to 900 s below 5M nodes, 900 to 2,400 s from 5M.
- **Warehouse engines (gsql2rsql, prograph).** Run from a serverless job, [`jobs/warehouse_bench.py`](../jobs/warehouse_bench.py). Serverless PRO warehouse, current channel, one cluster, result cache off. Small for every size, Medium for 10M and 15M. 4 runs per query up to 400k nodes, 3 up to 1.2M, 2 above; 600 s statement timeout. `engine_ms` is the warehouse's own `total_time_ms` from query history.
- **nodeweave.** Run by a separate serverless Spark job whose code is not in this repo; only its result rows are published. One cold run per algorithm per size. Times include Spark planning and the table checkpoints the library writes during iterative algorithms. Its setup step only defines the input DataFrames (2 to 4 s), so the reading cost lands in the first algorithm.
- **GraphFrames (`graphframes_classic`).** Run via [`jobs/graphframes_bench.py`](../jobs/graphframes_bench.py) (`graphframes-py` `0.12.3`, `graphframes-spark3_2.12`, DBR `16.4.x-scala2.12` / Spark `3.5.2`) on classic `r6i.xlarge` job clusters (`4` cores / `32 GB` per node) across `2`, `4`, and `8` workers under the `Job Compute` policy (`SINGLE_USER`). Setup loads and deduplicates the Delta vertex/edge tables, partitions by `2 * worker_cores`, and caches both directed and undirected-simple `GraphFrame` objects in `MEMORY_AND_DISK`. Runs one cold execution per algorithm per size with `--use-local-checkpoints`, `--pr-max-iter 30`, `--wcc-algorithm two_phase` (`broadcastThreshold=-1`, `checkpointInterval=2`), `--sp-algorithm graphx` (`as_reversed()`), exact `triangleCount()`, derived `clustering_coefficient` (`2*t/(k*(k-1))`), and `louvain` recorded as `unsupported`. Three datasets interrupted by Spot preemption on initial runs (`2w` `s400k`, `8w` `s4m` and `s10m`) were cleanly rerun with on-demand instances (`first_on_demand`) and replace the Spot-affected rows in [`results/runs/classic-analysis-graphframes.jsonl`](../results/runs/classic-analysis-graphframes.jsonl).
- **Isolation and the stall guard (apps).** Each (engine, size) pair runs in its own child process. A stall guard kills a child that prints nothing for 600 s (queries) or the algorithm limit plus 120 s (analysis), and records `timeout`. A child that exhausts the container takes the app down, and the next start records `oom` for that pair. Climbing stops at the first `oom`; larger sizes are recorded as `not_run_oom`.

## Reported status

The raw rows in `app_bench_results` are unchanged. The view `app_bench_results_final`, and the `reported_status` and `reported_reason` fields of the exported rows, apply three corrections. All tables and charts use the reported status.

- **Stall-guard timeouts at 95% or more of the memory limit are reported as `oom`, inferred.** All 63 such rows had memory at 99.1 to 99.4% of the container limit before the stall: the process was thrashing at the limit, not computing slowly. This is an inference from memory readings, not an observed kill. Shown as "OOM (inferred)".
- **Relate q2 at 3M and 4M is `harness_limited`.** Relate refuses to build a single value larger than its per-value safety limit, 256 MB by default (`RELATE_EXPRESSION_MEMORY_LIMIT`). q2 needs 368 MB at 3M. The harness left the default and the cells were not rerun, so they are **not conclusive**.
- **XLARGE Louvain at 4M is `harness_limited`.** The harness allowed 900 s below 5M nodes; Louvain needs about 1,200 s here (849 s at 3M, 1,592 s at 5M). Not rerun, so **not conclusive**.

Three algorithm timeouts were not relabelled, because the algorithm's own time limit fired, not the stall guard: Louvain and triangle count at 2M on MEDIUM, and Louvain at 3M on LARGE. All three ran at 99% of the memory limit, so they are probably memory-bound too.

## Not run: out of memory

- **Relate at 5M and above: the `.rl` build ran out of memory on serverless.** The build peaks at about 3.9 GB per million nodes: about 20 GB at 5M, 31 GB at 7M, 43 GB at 10M and 63 GB at 15M. A serverless job driver gives about 15.6 GB, or about 31.5 GB on the larger size. The 5M build restarted the driver twice. The workspace allows serverless compute only, so a large-memory classic cluster was not an option.
- **NetworkX at 7M and above: projected out of memory.** At about 7 GB per million nodes after opening (query track), 7M needs about 48 to 50 GB just to open, and XLARGE has 48 GB, with 47.7 GB already used at 5M. Not attempted.
- **Within the ladder**, sizes above an engine's first `oom` are recorded as "not run (OOM)".

## Memory per million nodes

![Memory by size](../images/memory-by-size.png)

**Measured** (setup-row peak RSS after opening the graph, on XLARGE where memory is not constrained):

| Engine | 1M | 2M | 4M | 5M | Fit, 1M to largest |
|---|---|---|---|---|---|
| Relate (open) | 3.0 GB | 6.1 GB | 12.4 GB | not built | about 3.1 GB per million nodes |
| Relate (peak with reload) | 6.0 GB | 12.2 GB | 24.9 GB | not built | about 6.2 GB per million nodes |
| NetworkX, retrieval (open) | 7.2 GB | 14.2 GB | 27.5 GB | 34.5 GB | about 7 GB per million nodes |
| NetworkX, analysis (open) | 3.1 GB | 6.0 GB | 11.5 GB | 14.2 GB | about 2.8 GB per million nodes (about 5 GB at peak during the algorithms) |

**Projected** (linear fit, not measured): Relate would open 5M in about 15 GB and 15M in about 47 GB, if the `.rl` files could be built, and twice that for a reload. NetworkX would need about 48 to 50 GB at 7M just to open the graph, and about 100 GB at 15M.

nodeweave's driver process peaked at 1.6 to 3.1 GB at every size up to 15M. Spark executor memory is managed by serverless and was not measured.

The full setup, reload and peak-memory table per engine, size and app is in [`results/SUMMARY.md`](../results/SUMMARY.md#setup-reload-and-memory-in-process-engines).

## Known issues by tool

**gsql2rsql 0.12.2**
- Caps unbounded variable-length paths at 10 hops with no warning: it injects a depth limit into the recursive CTE, so q5 returns 42 of 385 rows at every size. Use explicit bounds such as `*1..N` and test the results.
- Fails to translate q2 (`WITH` aggregate, `ORDER BY`, `LIMIT`, then `MATCH`): `Unresolved column reference: total_units ... bug in ColumnResolver`. A loud failure, so it is safe.

**prograph 1.5.0**
- Returns NULL, with no error, for a property missing from its YAML mapping, so an incomplete mapping gives silent wrong answers. (Not triggered here: every queried property is mapped.)
- Turns an untyped variable-length pattern into a union over every label and type pair: q4 is 85 KB of SQL and the slowest query in the benchmark (27 s at 1M, 129 s at 15M on Small).
- Declares `Requires-Python >=3.12` and needs a newer pyarrow than serverless jobs ship; the job installs it into a private folder and runs each query in a child process ([`prograph_warehouse.py`](../graphbench/adapters/prograph_warehouse.py)). It works, but it is unsupported by the package.

**Ontop 5.5.0** (SPARQL 1.1 track)
- Does not translate recursive / arbitrary-length SPARQL property paths (`(p|^p)+` / `*`): `q5_vlp_unbounded` fails loudly with `OntopUnsupportedInputQueryException`.
- Tomcat JDBC Pool bypasses `DriverManager` by loading the configured driver class directly, so [`ontop_warehouse.py`](../graphbench/adapters/ontop_warehouse.py) compiles a child-first `com.databricks.client.jdbc.Driver` shim that enforces `SET use_cached_result = false` and `SET STATEMENT_TIMEOUT` on every opened connection.

**Relate 1.5.0**
- Default per-value limit of 256 MB (`RELATE_EXPRESSION_MEMORY_LIMIT`) stops q2 at 3M and above, in the app and in the reference build. Set it explicitly for large graphs.
- Globally sorted queries (q1, q3) scan and sort the whole graph: q3 takes 95 s at 1M and about 190 s at 2M.
- A reload holds two copies of the graph (about 6.2 GB per million nodes).

**nodeweave 0.5.0** (found in a separate review of the library; none of these is triggered by this data, which has no self-loops, no NULL IDs, no dangling edges, and shortest paths of at most 23 hops)
- `shortestPaths` treats nodes more than 100 hops away as unreachable, with no warning and no parameter to change it.
- `localClusteringCoefficient` (and the node-similarity measures) do not drop self-loops, so a self-loop inflates a node's degree and creates false triangles.
- NULL IDs are dropped silently on the distributed Spark path, but merged into one synthetic node on the in-driver fast path, so the two paths can disagree. Input validation is optional and does not check for NULL or duplicate IDs.
- Edges whose endpoints are not in the vertex table are handled differently by the fast path (counted, changing N for PageRank) and the distributed path (dropped).
- A missing `weight` column is silently treated as 1.0 for Louvain and related algorithms; NULL weights become 1.0 on the fast path but stay NULL on the distributed path.
- No Cypher or other declarative query language: retrieval queries would have to be hand-written as DataFrame code on a motif DSL.

**GraphFrames 0.12.3** (`graphframes_classic`)
- No Louvain modularity community detection (`labelPropagation` is not Louvain; `louvain` is recorded as `unsupported`).
- No built-in local clustering coefficient API: [`graphframes_adapter.py`](../graphbench/analysis/graphframes_adapter.py) derives it from `triangleCount(algorithm="exact")` joined with undirected `degrees`, duplicating the triangle-count cost unless explicitly cached across algorithms.
- `pageRank()` rejects specifying both `maxIter` and `tol` simultaneously (`maxIter=30` was used; `tol=1e-7` can trigger many checkpointed iterations), and outputs raw scores summing to `N` rather than `1.0`, requiring L1 normalization (`score / sum(scores)`) for comparison with NetworkX and `nodeweave`.
- `shortestPaths()` computes distances *from every vertex toward landmarks*, so directed out-distances from the 5 fixed sources require `g.as_reversed()` with `is_directed=True`.
- Classic Spark RDD checkpointing (`sc.setCheckpointDir("dbfs:/Volumes/...")`) fails on Unity Catalog `SINGLE_USER` clusters with `UnsupportedOperationException`, requiring `--use-local-checkpoints` (executor memory/disk) or a non-UC external checkpoint directory; with local checkpoints, Spot instance termination drops cached checkpoint RDD blocks (`CHECKPOINT_RDD_BLOCK_ID_NOT_FOUND`), so long runs should use on-demand nodes or external checkpoint storage.

## Limitations and lessons

- **The stall guard mislabelled memory exhaustion as timeouts.** A process thrashing at the memory limit stops printing, so the stall guard killed it and recorded `timeout`, and because the ladder stopped climbing only on `oom`, it kept trying larger sizes. The reported status relabels these rows; a better harness would classify a stall at 95% or more of the limit as out of memory and stop climbing.
- **Relate's reload doubles memory.** A live refresh needs headroom for two copies, or a restart. The reload fails one size before a cold open on MEDIUM and LARGE.
- **The algorithm time limits were tight in one place.** XLARGE Louvain at 4M needed about 1,200 s against a 900 s limit.
- **Serverless only.** The `.rl` build is capped by the serverless driver's memory (about 15.6 or 31.5 GB). Builds in parallel tasks of one job run share one driver and all ran out of memory together. Run builds one per job run.
- **The `.rl` build is slow.** It scales at about N^1.1 and runs about 2.5 times slower per node on the serverless driver than on a laptop. The 1.5M build took about 20 minutes; the failed 5M builds ran about 73 minutes before the driver restarted.
- **Jobs cannot call apps.** A job's runtime credential gets 401 from the app API, hence the trigger-file pattern ([architecture](architecture.md)).
- **LARGE apps have 12 GB, not 16 GB.** Measured from the cgroup inside the container.
- **nodeweave changes execution path with size.** PageRank, WCC and Louvain run on the driver up to 2M nodes (8.3M edges) and as distributed Spark from 3M (12.4M edges), so their time jumps there (PageRank: 25 s at 2M, 215 s at 3M). Louvain jumps again from 162 s at 5M to 669 s at 7M.

- **GraphFrames classic runs scale cleanly with worker count above 1M nodes, and Spot preemption interacts badly with local checkpoints.** Moving from `2w` (`8` cores) to `8w` (`32` cores) cut `15M` runtimes `2.4x–4.7x` (`clustering_coefficient` dropped from `475.8 s` to `101.0 s`) and eliminated the `2w` `1,200 s` `bfs_shortest_paths` timeout at `10M` and `15M`. Because UC Volumes cannot host RDD checkpoints on `SINGLE_USER` clusters, Spot evictions (`2w` `s400k`, `8w` `s4m`/`s10m`) initially caused checkpoint-block loss or slow task recovery; rerunning those three datasets on on-demand nodes resolved every Spot anomaly.

## Which option when

| Situation | Choose | Why |
|---|---|---|
| Interactive neighborhood and path queries in Cypher, graph up to about 2M nodes (any app size) or 4M (LARGE or XLARGE) | **Relate in a Databricks App** | Sub-millisecond point lookups, 0.2 s bounded paths. Needs a job to rebuild the `.rl` snapshot from Delta (capped near 4M nodes on serverless) and twice the memory for a live reload. Avoid whole-graph sorts. |
| Data too big for app memory, or that must stay in Delta, with a fixed and tested set of queries | **gsql2rsql on a SQL warehouse** | Faster translated path queries, no ceiling up to 15M nodes. Bound every variable-length pattern and test each query against a reference. Alpha, single author. |
| Same, but correctness matters more than path latency, or queries change often | **prograph on a SQL warehouse** | Correct everywhere it could be checked, but path queries take 20 s to 2 minutes. Type variable-length patterns, map every property, use a larger warehouse for big graphs. Beta, one maintainer. |
| Components, BFS and PageRank on a graph up to about 5M nodes | **NetworkX in an XLARGE app** | Fastest components and BFS at every size it holds, and PageRank from 3M. Louvain is slow (27 minutes at 5M). |
| Open-source distributed Spark graph algorithms (`> 5M` nodes) on classic compute (`Louvain` not required) | **GraphFrames on classic Spark** | Apache-2.0, runs to `15M` (`62M` edges) on `4`–`8` `r6i.xlarge` workers (`1.7–5.5` min per algorithm at `15M`), faster than `nodeweave` on `15M` WCC and clustering coefficient at `8w`, no proprietary dependency; use on-demand workers or external S3/HDFS checkpoints if running `--use-local-checkpoints`. |
| Graph algorithms beyond 5M nodes when Louvain or fast serverless triangle count is needed | **nodeweave on serverless Spark** | All six algorithms at 15M nodes, 47 s to 12.5 minutes each, with no memory ceiling hit and serverless execution. Proprietary; see its known issues. |

## Laptop baseline

The original laptop benchmark (one Apple arm64 laptop, a uniform random graph, relate-db 1.5.0 and NetworkX 3.3) lives in [`laptop_baseline/README.md`](../laptop_baseline/README.md). Main findings: NetworkX builds a graph from Parquet 6 to 7 times faster (15 s vs 97 s at 4M edges); reopening a saved Relate store is about 4 times faster than rebuilding NetworkX (3.5 s vs 14.7 s); Relate is cheaper for small durable writes (0.3 ms per edge vs about 300 ms to re-pickle 100k edges); both used about 5 to 6 GB at 4M edges.
