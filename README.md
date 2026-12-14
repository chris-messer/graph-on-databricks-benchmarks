# Graph on Databricks benchmarks

> Seeded from [chris-messer/relate-vs-networkx-benchmarks](https://github.com/chris-messer/relate-vs-networkx-benchmarks), with its history preserved. The original laptop benchmark lives on in [`laptop_baseline/`](laptop_baseline/README.md).

**TL;DR.** This repo benchmarks ways to run Cypher-style graph queries on Databricks data and makes it easy to add more. There are two families. The first holds the whole graph in the memory of a Databricks App: [Relate](https://github.com/relatedb/relate), an embedded Cypher database, plus [NetworkX](https://networkx.org) as a hand-coded baseline. The second translates Cypher to SQL and runs it on a serverless SQL warehouse over Delta tables: [gsql2rsql](https://pypi.org/project/gsql2rsql/) and [prograph](https://gitlab.com/briceg/prograph). Every engine runs the same seven queries over the same seeded supply-chain graph, at sizes from 814 nodes to 2 million nodes. Each answer is checked against a reference.

What the numbers say:

- **Relate in an app is the fastest Cypher engine for local traversals.** Point lookups take under a millisecond and path queries about 0.1 to 0.3 s, at every size up to 2M nodes. It is slow on queries that must sort the whole graph (100 s for the ordered three-hop query at 1M nodes). The whole graph must also fit in app memory: MEDIUM (8 GB) holds about 2M nodes and 8M edges.
- **The warehouse translators have no memory ceiling and no export step.** They pay a floor of about 0.5 to 1 s per query at every size, and their time grows slowly with data.
  - **gsql2rsql** is the faster translator on path queries (3.2 s at 1M). It silently returns a wrong answer for unbounded paths, because it caps them at 10 hops, and one query does not translate.
  - **prograph** answered all 7 queries correctly at every scale, but its path queries are slow (30 to 46 s at 1M).
- **NetworkX** is the fastest on most queries, because each query is hand-written Python rather than Cypher. It needs about twice Relate's memory: 7.2 GB at 1M nodes, right at the MEDIUM limit.

## Contents

- [What is compared and why](#what-is-compared-and-why)
- [Engines](#engines)
- [Datasets](#datasets)
- [Queries and correctness](#queries-and-correctness)
- [How it is measured](#how-it-is-measured)
- [Results](#results)
- [Memory ceiling and app compute size](#memory-ceiling-and-app-compute-size)
- [Correctness findings](#correctness-findings)
- [Which option when](#which-option-when)
- [How to run](#how-to-run)
- [How to add an engine](#how-to-add-an-engine)
- [Results format (for the showcase app)](#results-format-for-the-showcase-app)
- [Repo layout](#repo-layout)
- [Scratch resources in the workspace](#scratch-resources-in-the-workspace)
- [Laptop baseline: Relate vs NetworkX (laptop only)](#laptop-baseline-relate-vs-networkx-laptop-only)

## What is compared and why

A Databricks customer with graph-shaped data in Delta (suppliers, parts, plants, products, customers) wants to ask graph questions in Cypher. Two architectures can answer them on the platform:

1. **In-memory engine inside a Databricks App.** Export the graph to a file, load it into the app process, and answer queries from RAM. This is fast and interactive, but bounded by app memory, and the file must be rebuilt when Delta changes.
2. **Cypher-to-SQL on a SQL warehouse.** Translate each Cypher query to Databricks SQL, using recursive CTEs for variable-length paths, and run it where the data already lives. There is no copy and no memory ceiling, but every query pays warehouse latency, and correctness depends on the translator.

The benchmark measures both from the same client (the benchmark app), on the same graph and queries, and checks every answer. It records failures and wrong answers as results instead of dropping them.

## Engines

| Engine | Adapter(s) | Version | License | Maturity | Runs in |
|---|---|---|---|---|---|
| [Relate](https://github.com/relatedb/relate) | `relate_databricks_app`, `relate_local` | relate-db 1.5.0 | Apache-2.0 | PyPI status "Alpha". Native embedded engine; read-only `.rl` store, single process. | App process (or laptop) |
| [NetworkX](https://networkx.org) | `networkx_databricks_app`, `networkx_local` | 3.3 | BSD-3-Clause | Production/Stable. No query language: each query is hand-written Python in [`networkx_engine.py`](graphbench/adapters/networkx_engine.py). | App process (or laptop) |
| [gsql2rsql](https://pypi.org/project/gsql2rsql/) | `gsql2rsql_warehouse` | 0.12.2 | MIT | PyPI status "Alpha", single author. openCypher to Databricks SQL with recursive CTEs. | Serverless SQL warehouse |
| [prograph](https://gitlab.com/briceg/prograph) | `prograph_warehouse` | 1.5.0 | Apache-2.0 | PyPI status "Beta", one maintainer, frequent releases. Multi-backend graph query engine; Databricks backend driven by a YAML mapping. | Serverless SQL warehouse |

Notes:

- prograph declares `Requires-Python >=3.12`, but the Databricks Apps runtime is Python 3.11. It is pure Python and works on 3.11 in these tests. The app installs it at startup with `pip install --no-deps --ignore-requires-python prograph==1.5.0` into `/tmp` (see `ensure_prograph` in [`prograph_warehouse.py`](graphbench/adapters/prograph_warehouse.py)). That works but is unsupported by the package. Its dependencies are listed in `requirements.txt`.
- The NetworkX column is what you get by coding each query by hand. It is not a query engine. Hand-written code can exploit the query: for example, q3 walks suppliers in sorted order and stops at 300 rows, which Relate's planner does not do. Read NetworkX as a lower bound, not as a peer.
- Warehouse: serverless, size Small, PRO, current channel, one cluster, result cache off. These descriptors are recorded on every row under `compute`.

## Datasets

All datasets come from one seeded generator, [`graphbench/supply_chain.py`](graphbench/supply_chain.py). It is the generator of the original Relate proof of concept, which builds one "cluster": 814 nodes and 3,226 edges over 6 labels (Supplier, Part, Product, Plant, DistributionCenter, Customer) and 7 relationship types. Larger datasets stack K clusters, using seed + c and ID suffix `.kNNNN`. Cluster 0 is exactly the POC graph. Clusters are joined by cross-cluster `ORDERS` (20% of customers), `SUPPLIES` (10% of parts) and `SHIPS_TO` (one per plant) edges. `MADE_AT` never crosses clusters, so the unbounded path query q5 returns the same 385 rows at every scale. That makes it a clean probe for path-depth bugs.

| Dataset | Clusters | Nodes | Edges | `.rl` file | Used for |
|---|---|---|---|---|---|
| `poc` | 1 | 814 | 3,226 | 1.5 MB | all engines |
| `s100k` | 123 | 100,506 | 415,481 | 83 MB | all engines |
| `s400k` | 491 | 401,156 | 1,657,886 | 133 MB | in-app engines |
| `s1m` | 1,229 | 1,004,173 | 4,149,619 | 184 MB | all engines (from the app), laptop |
| `s2m` | 2,458 | 2,008,348 | 8,297,535 | 287 MB | memory-ceiling probe (in-app engines) |

Each dataset is written as typed Parquet, a Relate `.rl` store, a reference answer file and a manifest. These are uploaded to the volume, and for warehouse runs loaded into two Delta tables: `nodes_<ds>` and `edges_<ds>`.

**Why typed, wide, sparse columns instead of a JSON properties column.** Node and edge properties are real typed columns: `nodes_<ds>(id, label, name, country, tier, risk_score, critical, ...)` and `edges_<ds>(src, dst, type, units_ytd, transit_days, ...)`. A column is NULL where a property does not apply to that label. There are three reasons:

- gsql2rsql binds Cypher properties to table columns only, and cannot read properties out of a JSON or map column.
- prograph maps each property to a column in its YAML mapping. A property that is not mapped (for example, one that only exists inside JSON) comes back as NULL with no error, which is a silent wrong answer. Typed columns make every property mappable.
- Typed columns give the warehouse statistics and file pruning, and make `WHERE pt.critical = true` a plain boolean filter instead of a JSON parse.

## Queries and correctness

The query set is versioned in [`benchmarks/spec.yaml`](benchmarks/spec.yaml) (`spec_version: "1.0"`). Each query has Cypher text, a category, and a result key used for correctness. NetworkX equivalents are in [`networkx_engine.py`](graphbench/adapters/networkx_engine.py).

| Id | What it asks | Category | Rows (poc / s100k / s1m) |
|---|---|---|---|
| `q1_one_hop` | First 300 supplier→part pairs, ordered | fixed hop, global sort | 300 / 300 / 300 |
| `q2_topk_then_match` | Top 10 customers by units ordered, then their products | aggregate, then match | 70 / 78 / 79 |
| `q3_three_hop` | First 300 supplier→part→product←customer chains, ordered | fixed hop, global sort | 300 / 300 / 300 |
| `q4_vlp_bounded` | Parts reachable from plant PLT-01 in 1 to 4 hops, any type and direction | variable-length, bounded | 312 / 1,161 / 1,221 |
| `q5_vlp_unbounded` | Nodes reachable over `MADE_AT*`, with hop count | variable-length, unbounded | 385 / 385 / 385 |
| `q6_point_two_hop` | Suppliers of parts used in product PRD-001 | point lookup | 19 / 19 / 19 |
| `q7_single_sourced_critical` | Critical parts with exactly one supplier | filter, aggregate | 5 / 624 / 6,392 |

**Reference answers.** For each dataset, [`graphbench/reference.py`](graphbench/reference.py) runs every query on Relate and on NetworkX, and writes `expected.json`. The two agree on all 7 queries at every scale (poc, s100k, s400k, s1m, s2m). Relate's answer is the reference.

**Checking.** Each engine's rows are reduced to key tuples defined per query in the spec. Entities are reduced to their `id` property, and the tuples are compared with the reference as a multiset. Every query row gets `correct` and a `correctness_flag`:

- `correct`: the rows match the reference.
- `silent_wrong_answer`: the engine reported success but returned different rows.
- `unverified`: there is no reference to compare with.

Failures are rows too: `unsupported`, `translate_error`, `error`, `timeout` and `oom`. The runner stops repeating a query after its first failure.

## How it is measured

- **Client.** The headline numbers are measured inside the benchmark app ([`app/main.py`](app/main.py), compute size MEDIUM). It runs the in-process engines and also acts as the client for the warehouse engines, so every engine is timed from the same place. The warehouse engines were also run from a laptop, which is labelled "(from laptop)".
- **Cold and warm.** Each query runs N times in one process. Run 0 is `cold` and the rest are `warm`. Tables report the median of the warm runs. N is 4 for poc to s1m in-app, 3 for the s1m warehouse runs, and 2 for the s2m ceiling probe.
- **End-to-end vs engine time.**
  - `e2e_ms` is what the client sees: translation, execution and fetching all rows.
  - `engine_ms` for in-process engines is the execute-plus-fetch time in the engine.
  - For warehouse engines, `engine_ms` is the warehouse's own `total_time_ms` for the run's statements, from the query history API. Statements are matched to each run's client-side time window, filtered to the adapter's principal and to the Python SQL connector, so other activity under the same user is excluded. Each run's statement count matches what the adapter issued.
  - The difference is network, fetch, translation and client overhead.
- **No result cache.** Warehouse sessions run `SET use_cached_result = false`, and the matcher ignores any cache hits.
- **Isolation and memory.** Each (engine, dataset) pair runs in its own child process. A watchdog samples the process tree's RSS. Inside the app it kills the child at the cgroup memory limit minus the parent's RSS minus a 400 MB margin; on the laptop there is no limit. A killed child produces `oom` rows, not missing rows. Peak RSS comes from `ru_maxrss`.
- **Setup.** Relate's setup is downloading the `.rl` file from the volume through the Files API, because Apps have no `/Volumes` mount, and then opening it. NetworkX's setup is downloading Parquet and building a `MultiDiGraph`. Warehouse engines connect and set up the session. Setup is recorded as a `phase: setup` row.
- **Timeouts.** 300 s per query run.

## Results

Warm median end-to-end time per query, in ms unless marked s. **Bold** means a silent wrong answer. Source: `results/runs/*.jsonl`, regenerate with `python -m graphbench.summarize`. Column labels are adapter names: `*_databricks_app` engines run inside the MEDIUM app, warehouse engines are labelled with where the client ran, and `*_local` is the laptop (Apple arm64, 64 GB).

### POC: 814 nodes / 3,226 edges

| Query | relate_databricks_app | networkx_databricks_app | gsql2rsql_warehouse (from app) | gsql2rsql_warehouse (from laptop) | prograph_warehouse (from app) | prograph_warehouse (from laptop) | relate_local | networkx_local |
|---|---|---|---|---|---|---|---|---|
| `q1_one_hop` | 4.8 | 1.8 | 518 | 589 | 1,354 | 1,270 | 2.5 | 0.7 |
| `q2_topk_then_match` | 4.2 | 2.1 | translate error | translate error | 3,148 | 2,440 | 2.4 | 1.0 |
| `q3_three_hop` | 91 | 0.7 | 623 | 678 | 586 | 648 | 60 | 0.2 |
| `q4_vlp_bounded` | 139 | 1.4 | 2,242 | 2,209 | 18.8 s | 18.7 s | 90 | 0.5 |
| `q5_vlp_unbounded` | 13 | 6.3 | 3,652 **wrong (42 of 385 rows)** | 3,693 **wrong (42 of 385 rows)** | 27.2 s | 28.2 s | 9.9 | 3.3 |
| `q6_point_two_hop` | 0.3 | 0.1 | 637 | 680 | 509 | 604 | 0.1 | 0.0 |
| `q7_single_sourced_critical` | 0.4 | 0.3 | 528 | 541 | 522 | 591 | 0.2 | 0.1 |

### 100k: 100,506 nodes / 415,481 edges

| Query | relate_databricks_app | networkx_databricks_app | gsql2rsql_warehouse (from app) | gsql2rsql_warehouse (from laptop) | prograph_warehouse (from app) | prograph_warehouse (from laptop) | relate_local | networkx_local |
|---|---|---|---|---|---|---|---|---|
| `q1_one_hop` | 189 | 301 | 580 | 703 | 1,559 | 1,775 | 119 | 118 |
| `q2_topk_then_match` | 518 | 357 | translate error | translate error | 2,594 | 2,763 | 281 | 150 |
| `q3_three_hop` | 10.1 s | 1.1 | 822 | 951 | 848 | 911 | 6,507 | 0.6 |
| `q4_vlp_bounded` | 181 | 8.5 | 2,452 | 2,570 | 21.2 s | 20.6 s | 103 | 3.3 |
| `q5_vlp_unbounded` | 21 | 6.9 | 3,788 **wrong (42 of 385 rows)** | 3,731 **wrong (42 of 385 rows)** | 30.2 s | 30.3 s | 13 | 3.4 |
| `q6_point_two_hop` | 0.2 | 0.1 | 704 | 769 | 552 | 616 | 0.1 | 0.0 |
| `q7_single_sourced_critical` | 33 | 55 | 509 | 573 | 644 | 742 | 17 | 20 |

### 400k: 401,156 nodes / 1,657,886 edges (in-app engines only)

| Query | relate_databricks_app | networkx_databricks_app |
|---|---|---|
| `q1_one_hop` | 697 | 1,232 |
| `q2_topk_then_match` | 2,189 | 1,583 |
| `q3_three_hop` | 40.3 s | 2.3 |
| `q4_vlp_bounded` | 175 | 11 |
| `q5_vlp_unbounded` | 37 | 7.5 |
| `q6_point_two_hop` | 0.2 | 0.1 |
| `q7_single_sourced_critical` | 154 | 214 |

### 1M: 1,004,173 nodes / 4,149,619 edges

| Query | relate_databricks_app | networkx_databricks_app | gsql2rsql_warehouse (from app) | prograph_warehouse (from app) | relate_local | networkx_local |
|---|---|---|---|---|---|---|
| `q1_one_hop` | 1,737 | 3,087 | 727 | 2,386 | 1,163 | 1,273 |
| `q2_topk_then_match` | 5,649 | 4,157 | translate error | 3,571 | 3,600 | 1,921 |
| `q3_three_hop` | 100.1 s | 5.6 | 1,251 | 1,212 | 74.8 s | 2.9 |
| `q4_vlp_bounded` | 167 | 9.3 | 3,196 | 34.3 s | 114 | 2.8 |
| `q5_vlp_unbounded` | 87 | 6.7 | 5,357 **wrong (42 of 385 rows)** | 46.2 s | 50 | 3.4 |
| `q6_point_two_hop` | 0.3 | 0.1 | 961 | 704 | 0.2 | 0.0 |
| `q7_single_sourced_critical` | 352 | 578 | 903 | 912 | 193 | 254 |

### 2M: 2,008,348 nodes / 8,297,535 edges (memory-ceiling probe, 1 warm run)

| Query | relate_databricks_app | networkx_databricks_app |
|---|---|---|
| `q1_one_hop` | 3,621 | OOM |
| `q2_topk_then_match` | 13.8 s | OOM |
| `q3_three_hop` | 202.5 s | OOM |
| `q4_vlp_bounded` | 200 | OOM |
| `q5_vlp_unbounded` | 282 | OOM |
| `q6_point_two_hop` | 0.4 | OOM |
| `q7_single_sourced_critical` | 885 | OOM |

![End-to-end query time by engine, measured inside the app](images/latency-by-engine.png)

Takeaways:

- At the POC size every in-app engine answers in milliseconds, and every warehouse query costs at least about 0.5 s.
- Relate's time stays flat for the point lookup and the bounded path query (q6, q4) as the graph grows 1,000x. The unbounded path query q5 grows only from 13 to 87 ms. Its globally sorted queries grow with the graph, especially q3, which takes 100 s at 1M because it materializes and sorts all three-hop chains.
- The warehouse engines grow slowly with data. gsql2rsql q1 goes from 518 ms at POC to 727 ms at 1M, and prograph q3 from 586 ms to 1.2 s.
- prograph's variable-length queries are the slowest results in the table (19 to 46 s). An untyped `-[*1..4]-` pattern becomes a union over every label and type pair: 85 KB of SQL for q4.

![Where warehouse time goes](images/warehouse-server-vs-client.png)

Most warehouse query time is spent in the warehouse. From the app, the client side (network, fetch and translation) adds about 40 to 140 ms per query, and up to about 0.5 s for prograph's three-statement q5. From the laptop it adds about 130 to 230 ms, and up to 1.6 s for that query. Laptop end-to-end times were 0.8 to 1.2 times the app's, because warehouse time varies from run to run by about as much as the client difference.

## Memory ceiling and app compute size

The benchmark app runs at compute size **MEDIUM**. It sees an **8,192 MB** cgroup memory limit and 4 CPUs. Apps also offer LARGE and XLARGE, which can be set with `--var app_compute_size=LARGE`; they were not measured here.

| Engine | Dataset | Status | Download (ms) | Open / load (ms) | Peak RSS (MB) | Memory limit (MB) |
|---|---|---|---|---|---|---|
| relate_databricks_app | poc | ok | – | 18 | 119 | 8,192 |
| relate_databricks_app | s100k | ok | 1,607 | 1,582 | 484 | 8,192 |
| relate_databricks_app | s400k | ok | 2,216 | 6,694 | 1,608 | 8,192 |
| relate_databricks_app | s1m | ok | 2,812 | 16.7 s | 3,295 | 8,192 |
| relate_databricks_app | s2m | ok | 4,333 | 36.9 s | 6,524 | 8,192 |
| networkx_databricks_app | poc | ok | – | 383 | 149 | 8,192 |
| networkx_databricks_app | s100k | ok | 1,216 | 4,569 | 974 | 8,192 |
| networkx_databricks_app | s400k | ok | 1,277 | 16.0 s | 3,039 | 8,192 |
| networkx_databricks_app | s1m | ok | 1,848 | 39.6 s | 7,162 | 8,192 |
| networkx_databricks_app | s2m | oom | – | – | 7,677 | 8,192 |
| relate_local | poc | ok | – | 41 | 124 | 65,536 |
| relate_local | s100k | ok | – | 526 | 524 | 65,536 |
| relate_local | s1m | ok | – | 5,823 | 3,602 | 65,536 |
| networkx_local | poc | ok | – | 365 | 130 | 65,536 |
| networkx_local | s100k | ok | – | 1,878 | 885 | 65,536 |
| networkx_local | s1m | ok | – | 19.2 s | 6,360 | 65,536 |

![Memory and load time of the in-process engines](images/in-process-memory-and-load.png)

**The ceiling on MEDIUM (8 GB):**

- **Relate fits 2M nodes and 8.3M edges.** Its peak was 6.5 GB, all 7 queries were correct, and setup took 4.3 s to download plus 37 s to open. Memory grows about linearly, at roughly 3.2 GB per million nodes for this graph (about 4 edges per node, with their typed properties). That puts the practical ceiling on MEDIUM at about 2.3M nodes and 9.5M edges. Leave headroom for queries that build large intermediate results.
- **NetworkX fits 1M nodes (7.2 GB peak) but not 2M.** At 2M the watchdog killed it at 7.7 GB while it was still building the graph. Its ceiling on MEDIUM is about 1.1M nodes.
- **Peak memory is a property of the graph, not the platform.** Laptop peaks at 1M were similar: 3.6 GB for Relate and 6.4 GB for NetworkX.
- **The app CPU is slower than the laptop's.** Opening the 1M `.rl` store took 16.7 s in the app vs 5.8 s on the laptop, and in-app queries at 1M ran 1.3 to 1.8 times slower for Relate and about 2 times slower for NetworkX.
- **LARGE and XLARGE were not measured.** To find their ceilings, redeploy with `--var app_compute_size=LARGE` and rerun the probe:

```bash
databricks bundle deploy -p <your-profile> --var app_compute_size=LARGE
databricks bundle run graph_bench_runner -p <your-profile>
.venv/bin/python scripts/app_client.py run --engines relate_databricks_app,networkx_databricks_app --datasets s2m --runs 2
```

## Correctness findings

![Correctness matrix](images/correctness-matrix.png)

- **gsql2rsql 0.12.2 silently truncates unbounded paths.** For `-[:MADE_AT*]-` it injects a depth limit of 10 into the recursive CTE. q5 returns 42 of the 385 expected rows at every scale. Every missing row is 11 or more hops away, and there is no error or warning. Use explicit bounds such as `*1..N` and test the results.
- **gsql2rsql fails to translate q2** (`WITH` aggregate, `ORDER BY`, `LIMIT`, then `MATCH`). The error is `Unresolved column reference: total_units ... bug in ColumnResolver`. This is a loud failure, so it is safe.
- **prograph 1.5.0 answered all 7 queries correctly at every scale tested.** Two traps were found while building the adapter:
  - A property that is missing from the YAML mapping is returned as NULL instead of raising an error, which is a silent wrong answer if the mapping is incomplete.
  - Untyped variable-length patterns produce very large SQL and run slowly (q4: 85 KB of SQL, about 19 to 34 s).
- **Relate and NetworkX agree on every query and scale.** Relate's limits are about capacity, not correctness:
  - The whole graph must fit in RAM.
  - Globally ordered multi-hop queries (q3) are slow at scale.
  - The `.rl` store is a read-only snapshot that must be rebuilt from Delta (219 s on a laptop at 1M nodes).
- **Ties matter.** The original POC's q2 sorted only by total units, so it could return different rows at the cutoff. The spec adds a tiebreak (`ORDER BY total_units DESC, c.id`) so that the answer is deterministic.

## Which option when

| Situation | Choose | Why |
|---|---|---|
| Interactive exploration, neighborhood and path queries, a graph that fits in app RAM (about 2M nodes / 8M edges on MEDIUM) | **Relate in a Databricks App** | Sub-millisecond point lookups and 0.1 to 0.3 s path queries. Cypher as-is. It needs a pipeline to rebuild the `.rl` snapshot from Delta, and about 20 to 40 s to download and open at startup. |
| Graph algorithms (PageRank, communities, shortest weighted paths) on data that fits in RAM | **NetworkX**, often on Relate query results | It has algorithms Relate lacks. It needs about twice Relate's memory, so its ceiling on MEDIUM is about 1M nodes. |
| Data too big for app memory, or data that must stay in Delta with no copy, with a fixed and tested set of queries | **gsql2rsql on a SQL warehouse** | It has the fastest translated path queries. Bound every variable-length pattern explicitly, test each query against a reference, and expect at least 0.5 to 1 s per query. Alpha, single author. |
| Same, but correctness matters more than path latency, or the queries change often | **prograph on a SQL warehouse** | All answers were correct here, but path queries took tens of seconds. Type your variable-length patterns, and map every property you query. Beta, one maintainer, needs the Python 3.11 workaround in Apps. |
| Very large graphs, or whole-graph analytics | Neither family as tested here | Look at Spark-based graph processing (GraphFrames) on a cluster. This repo does not measure it yet; add an adapter. |

## How to run

Prerequisites: Python 3.12 locally (prograph needs at least 3.12), the Databricks CLI with a configured profile, and a workspace with Unity Catalog, serverless SQL and Databricks Apps.

```bash
python3.12 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
export DATABRICKS_CONFIG_PROFILE=<your-profile>   # used by the scripts; host and warehouse come from the profile
export RELATE_TELEMETRY=off
```

**1. Deploy the bundle.** This creates the schema, the volume and the app. The defaults are catalog `messer_sandbox_catalog`, schema `graph_bench`, volume `bench`, and the warehouse named "Serverless Starter Warehouse". Override them with `--var`.

```bash
databricks bundle deploy -p <your-profile> [--var catalog=<catalog>]
databricks bundle run graph_bench_runner -p <your-profile>
.venv/bin/python scripts/grant_app.py            # USE SCHEMA + SELECT on the schema for the app's service principal
```

**2. Generate datasets.** This writes Parquet, the `.rl` store and the reference answers, uploads them to the volume, and creates the Delta tables:

```bash
.venv/bin/python scripts/generate_datasets.py --datasets poc,s100k --reference --upload --delta
.venv/bin/python scripts/generate_datasets.py --datasets s400k,s1m,s2m --reference --upload   # add --delta for warehouse runs
```

Optionally set `GRAPHBENCH_CATALOG`, `GRAPHBENCH_SCHEMA`, `GRAPHBENCH_VOLUME`, or `GRAPHBENCH_WAREHOUSE_ID` / `GRAPHBENCH_WAREHOUSE_NAME` to point the scripts elsewhere.

**3. Run the benchmarks from the app.** The client resolves the app URL and auth from your profile, polls, and saves rows locally:

```bash
.venv/bin/python scripts/app_client.py info
.venv/bin/python scripts/app_client.py run --engines relate_databricks_app,networkx_databricks_app,gsql2rsql_warehouse,prograph_warehouse \
    --datasets poc,s100k --runs 4 --out results/_raw/app-medium-A.jsonl
```

**4. Or run locally.** Warehouse adapters run from the laptop as the client; in-process adapters run on the laptop:

```bash
.venv/bin/python -m graphbench.run --engines relate_local,networkx_local --datasets poc,s100k --out results/_raw/laptop-local.jsonl
.venv/bin/python -m graphbench.run --engines gsql2rsql_warehouse,prograph_warehouse --datasets poc --out results/_raw/laptop-warehouse.jsonl
```

**5. Publish, summarize and chart.** Publishing scrubs workspace identifiers, validates rows against the schema, and writes to `results/runs/`:

```bash
.venv/bin/python scripts/publish_results.py results/_raw/app-medium-A.jsonl
.venv/bin/python -m graphbench.summarize
.venv/bin/python make_charts.py
.venv/bin/python scripts/check_public.py        # run before every push
```

`scripts/resolve_server_times.py` recomputes warehouse `engine_ms` from query history for already-collected rows. `scripts/cleanup.py` drops the large tables and volume files.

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
4. **Run it locally** with `python -m graphbench.run --engines <name> --datasets poc`. Results are checked against `expected.json` automatically. Then redeploy the app and run it there with `scripts/app_client.py run --engines <name> ...`.
5. **Publish and chart.** Add a color and short name in `make_charts.py` (`ENGINE_COLORS`, `SHORT`), and an entry in `ENGINE_ORDER` in `graphbench/summarize.py`.

To add a query, append it to `benchmarks/spec.yaml` with a `key`, add a NetworkX function with the same id, and rebuild the reference answers with `generate_datasets.py --reference`. Bump `spec_version` if existing query semantics change.

## Results format (for the showcase app)

Each run appends JSON Lines rows to `results/runs/<name>.jsonl`. Every row follows [`benchmarks/results.schema.json`](benchmarks/results.schema.json) (JSON Schema 2020-12, `schema_version: "1.0"`). The main fields:

| Field | Meaning |
|---|---|
| `run_id`, `timestamp` | One invocation of the runner; UTC time of the row |
| `engine`, `engine_version`, `spec_version` | Adapter name, package version, query-spec version |
| `dataset`, `scale` | Dataset name; `{clusters, nodes, edges}` |
| `phase` | `setup` (once per engine and dataset) or `query` |
| `query_id`, `query_category`, `run_index`, `run_kind` | Which query; 0 = `cold`, 1+ = `warm` |
| `status`, `error` | `ok`, `unsupported`, `translate_error`, `error`, `timeout`, `oom`, `skipped` |
| `rows`, `result_hash`, `correct`, `correctness_flag`, `correctness_detail`, `known_issue` | Answer and its check against the reference |
| `engine_ms`, `e2e_ms`, `translate_ms` | Timings (see [How it is measured](#how-it-is-measured)) |
| `peak_rss_mb`, `rss_mb` | Memory of the in-process engine |
| `compute` | Where the engine executed: `laptop`, `databricks_app` (with `app_compute_size`, `memory_limit_mb`, `cpu_count`) or `sql_warehouse` (with `warehouse_size`, `serverless`, `warehouse_type`, `channel`) |
| `client` | Where `e2e_ms` was measured: `laptop` or `databricks_app` |
| `metrics` | Engine extras: SQL size, statement count, warehouse timings, download and load times |

Published files contain no workspace hosts, IDs, URLs or user names. [`graphbench/summarize.py`](graphbench/summarize.py) is the reference reader. It turns rows into one record per (engine and client, dataset, query) with cold time, warm median, status and correctness, and the latest `run_id` wins.

**Left for the showcase app** (not built here):

- A UI over `results/runs/*.jsonl`, using `summarize.summarize()` as the data layer: filter by engine, scale and query, with charts like the ones above.
- Optionally, a "run now" button that calls the benchmark app's `POST /api/runs` and streams `GET /api/runs/{id}`.
- Decisions to make:
  - whether to show laptop rows
  - whether to add LARGE and XLARGE app runs to move the memory ceiling
  - whether to show the generated SQL (`sql_chars` is recorded today, not the text)
  - which engines to add next (for example GraphFrames on a cluster)

## Repo layout

```
benchmarks/spec.yaml            query spec (Cypher + result keys), datasets, reference engines
benchmarks/results.schema.json  JSON Schema for result rows
graphbench/                     harness: adapters/, run.py (runner + watchdog), reference.py, normalize.py,
                                datasets.py, supply_chain.py (generator), rl_build.py, warehouse.py,
                                results.py (rows + scrubbing), summarize.py, compute.py, spec.py, graph_schema.py
app/main.py                     benchmark runner app (FastAPI) deployed as a Databricks App
databricks.yml, resources/      bundle: schema, volume, app (+ warehouse and volume resources)
scripts/                        generate_datasets, app_client, grant_app, publish_results, resolve_server_times,
                                cleanup, check_public
results/runs/                   published, scrubbed result rows
results/laptop_baseline/        results of the original laptop benchmark
images/                         engine charts; images/laptop_baseline/ for the original charts
laptop_baseline/                original laptop benchmark scripts and write-up
make_charts.py                  regenerates all charts
```

## Scratch resources in the workspace

These resources are still in the sandbox workspace after the runs:

| Resource | Contents | State |
|---|---|---|
| Schema `messer_sandbox_catalog.graph_bench` (bundle-managed) | Delta tables `nodes_poc`, `edges_poc`, `nodes_s100k`, `edges_s100k` | kept so the POC and 100k warehouse runs reproduce without regenerating |
| Volume `messer_sandbox_catalog.graph_bench.bench` (bundle-managed) | `datasets/poc/`, `datasets/s100k/` (Parquet, `.rl`, reference answers, manifest) and `results/` (raw run files written by the app) | kept |
| App `graph-bench-runner` (bundle-managed, MEDIUM) | the benchmark runner | **stopped**; start it with `databricks bundle run graph_bench_runner -p <your-profile>` |
| Bundle files | the deployed source under the deploying user's `.bundle/graph-on-databricks-benchmarks` folder | kept |

The grant from `scripts/grant_app.py` (USE SCHEMA and SELECT on the schema, for the app's service principal) goes away with the schema. The 400k, 1M and 2M tables and volume files were removed with `scripts/cleanup.py`. Recreate them with `scripts/generate_datasets.py --datasets s1m --reference --upload --delta`; the generator is seeded, so the data is identical.

To remove everything:

```bash
databricks bundle destroy -p messer-sandbox
# if the schema is not removed because it still has tables:
#   DROP SCHEMA messer_sandbox_catalog.graph_bench CASCADE
```

## Laptop baseline: Relate vs NetworkX (laptop only)

> **These are laptop results, not Databricks results.** They come from the original repo: one Apple arm64 laptop, a uniform random graph, relate-db 1.5.0 and NetworkX 3.3. The full write-up, tables and reproduction steps are in [`laptop_baseline/README.md`](laptop_baseline/README.md).

The main findings:

- **Building a graph from source data.** NetworkX builds about 6 to 7 times faster from the same Parquet file: 15 s vs 97 s at 4M edges.
- **Reopening after a restart.** Reopening a saved Relate store is about 4 times faster than rebuilding NetworkX from Parquet: 3.5 s vs 14.7 s at 4M edges.
- **Small durable updates.** Relate is cheaper: 0.3 ms per single-edge write, vs about 300 ms to re-pickle a 100k-edge NetworkX graph.
- **One-off calls from a fresh process.** A Relate CLI call costs about 263 ms, vs 657 ms for a fresh NetworkX process that loads a pickle.
- **Memory.** Both used about 5 to 6 GB at 4M edges, and neither spills to disk.

![Build and full edge scan time by graph size (laptop)](images/laptop_baseline/sweep-build-and-scan.png)
