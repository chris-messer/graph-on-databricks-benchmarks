# Graph on Databricks benchmarks

Benchmarks of graph workloads on Databricks, on one seeded supply-chain graph at 11 sizes from 100k to 15M nodes.

## At a glance

| Track | What it tests | Tools | Headline answer |
|---|---|---|---|
| **Retrieval** | Answering 7 Cypher queries (plus equivalent SPARQL 1.1 queries) over graph data in Delta tables | [Relate](https://github.com/relatedb/relate), [NetworkX](https://networkx.org) (in a Databricks App); [gsql2rsql](https://github.com/graphlagoon/gsql2rsql), [prograph](https://pypi.org/project/prograph/), [Ontop](https://ontop-vkg.org) (on a SQL warehouse) | In-app engines answer in milliseconds but stop at 4M to 5M nodes (app or build memory). On a Small SQL warehouse, the Cypher and SPARQL translators ran to 15M at 0.4 to 130 s per query: `gsql2rsql` is fastest on paths but returns a wrong `q5` and fails to translate `q2`, `prograph` covers all 7 Cypher queries, and Ontop answers `q1–q4` and `q6–q7` accurately to 15M (`q5` unsupported). |
| **Analysis** | Whole-graph algorithms: PageRank, connected components, Louvain, BFS shortest paths, triangle count, clustering coefficient | NetworkX (in a Databricks App); nodeweave (on serverless Spark) | NetworkX is fastest on components and BFS but stops at 5M. nodeweave ran all six algorithms at 15M. The two engines agree wherever both ran. |

**How answers were judged.**
- Retrieval: checked against reference answers that two independent engines agree on, up to 2M nodes.
- Analysis: checked against NetworkX, Spark SQL and each other.
- [2. Source of truth](#2-source-of-truth) explains how, and names the weak spots.

## Contents

1. [What was evaluated](#1-what-was-evaluated)
2. [Source of truth](#2-source-of-truth)
3. [Retrieval results](#3-retrieval-results)
4. [Analysis results](#4-analysis-results)
5. [Where each tool tops out](#5-where-each-tool-tops-out)
6. [Caveats](#6-caveats)
7. [How it was run](#7-how-it-was-run)
8. [Reproduce and cleanup](#8-reproduce-and-cleanup)

## 1. What was evaluated

### 1.1 The two tracks

- **Retrieval**: answering graph questions (7 Cypher queries, [`benchmarks/spec.yaml`](benchmarks/spec.yaml), plus an equivalent SPARQL 1.1 track described in [`docs/sparql-track.md`](docs/sparql-track.md)) over graph data stored in Delta tables.
- **Analysis**: whole-graph algorithms (PageRank, connected components, Louvain, BFS shortest paths, triangle count, clustering coefficient; [`benchmarks/analysis_spec.yaml`](benchmarks/analysis_spec.yaml)).

### 1.2 Tools

| Tool | What it is | Track | Where it ran | Sizes tested |
|---|---|---|---|---|
| [Relate](https://github.com/relatedb/relate) [1.5.0](https://github.com/relatedb/relate/releases/tag/v1.5.0) | Embedded Cypher database; the graph is a prebuilt `.rl` file loaded into memory | Retrieval | Databricks App: MEDIUM, LARGE, XLARGE | 100k to 4M |
| [NetworkX](https://networkx.org) 3.3 | Python graph library; each retrieval query is hand-written Python, not Cypher | Retrieval and analysis | Databricks App: MEDIUM, LARGE, XLARGE | 100k to 5M |
| [gsql2rsql](https://github.com/graphlagoon/gsql2rsql) 0.12.2 | Translates openCypher to Databricks SQL (recursive CTEs) | Retrieval | Serverless SQL warehouse: Small (Medium at 10M and 15M) | 100k to 15M |
| [prograph](https://pypi.org/project/prograph/) 1.5.0 | Translates Cypher to SQL through a YAML mapping of tables to labels | Retrieval | Serverless SQL warehouse: Small (Medium at 10M and 15M) | 100k to 15M |
| [Ontop](https://ontop-vkg.org) 5.5.0 | Translates SPARQL 1.1 to Databricks SQL over OBDA mappings (`q5` unbounded path unsupported) | Retrieval (SPARQL 1.1) | Serverless SQL warehouse: Small (`PRO`, result cache off) | 100k to 15M |
| nodeweave 0.5.0 | Proprietary Databricks library: pure-Python, GraphFrames-style graph algorithms on Spark DataFrames (22 algorithms) | Analysis | Serverless Spark job | 100k to 15M |

`Sparqlify 0.9.8` and `D2RQ 0.8.1` were also evaluated for the SPARQL track and excluded because neither runs on Databricks serverless SQL warehouses; see [`docs/sparql-track.md`](docs/sparql-track.md#excluded-engines-sparqlify-098-and-d2rq-081) for what was tested and observed.

**App sizes** are Databricks App compute sizes. Measured memory limits: MEDIUM 8 GB, LARGE 12 GB (not 16), XLARGE 48 GB.

### 1.3 Why each tool is in one track only

| Tool | Not in the other track because |
|---|---|
| Relate | It has no algorithm library. |
| gsql2rsql, prograph, Ontop | They are query translators, not algorithm frameworks. |
| nodeweave | It has no Cypher or other retrieval language. |
| NetworkX | In both tracks, because it does both. |

## 2. Source of truth

An answer can only be "wrong" against an answer that is assumed right. This section says what that is for each track and size, and where it is weak.

### 2.1 The data

- **Synthetic and seeded.** Each size stacks copies ("clusters") of the 814-node graph from the original Relate proof of concept, each with its own seed (20261203 + cluster number). Seeded cross-cluster edges link the copies.
  - Code: [`graphbench/supply_chain.py`](graphbench/supply_chain.py) and [`graphbench/spark_gen.py`](graphbench/spark_gen.py), run on serverless Spark by [`jobs/generate_delta.py`](jobs/generate_delta.py) into Delta tables.
  - Sizes: 123 to 18,435 clusters, 100,506 to 15,061,762 nodes, 4.1 edges per node. Exact counts per size: [docs/details.md](docs/details.md#datasets).
- **Same data for every tool.** The apps load a Parquet export of the Delta tables. The warehouse engines query the Delta tables directly. nodeweave's rows report the same node and edge counts at every size.

### 2.2 Retrieval: expected answers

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

- **SPARQL 1.1 reference (`expected_sparql.json`).** Built by [`scripts/build_sparql_expected.py`](scripts/build_sparql_expected.py) using `pyoxigraph` `0.5.14` on the Parquet node/edge datasets and verified against `rdflib` `7.6.0` where feasible (`q2` and `q3` were verified only by `pyoxigraph`, because unindexed pure-Python BGP joins in `rdflib` timed out). For `q1–q4` and `q6–q7`, `expected_sparql.json` matches `expected.json` identically; `q5` uses an `approximate` 45-node reachability set ([`benchmarks/expected_sparql_q5.json`](benchmarks/expected_sparql_q5.json)). Above `4M`, Ontop matches `prograph`'s answer hash on all `6` supported queries (`66/66` agreement from `100k` to `15M`).

### 2.3 Analysis: reference per algorithm

The rules are in [`benchmarks/analysis_spec.yaml`](benchmarks/analysis_spec.yaml) and the code in [`graphbench/analysis/verify.py`](graphbench/analysis/verify.py). Each engine reports a summary per algorithm, and the summaries are compared.

<details><summary>Comparison rule and tolerance per algorithm</summary>

| Algorithm | Compared on | Tolerance |
|---|---|---|
| PageRank | Top 20 nodes by score | At least 85% overlap and rank correlation of at least 0.95. Scores must also be within 0.001, but scores are about 0.00005, so that rule never binds. |
| Connected components | Component count and size histogram | Exact |
| Louvain | Modularity and community count; labels are not compared because they are not deterministic | Modularity within 0.05; count within 50% (at least 5) |
| BFS | Reachable nodes, maximum distance and distance histogram for each of 5 fixed sources | Exact |
| Triangle count | Total, maximum per node, nodes with triangles | Exact |
| Clustering coefficient | Average and number of nonzero nodes | Average within 1e-9; count exact |

</details>

| Sizes | Reference | Basis | What it proves |
|---|---|---|---|
| 100k to 1M | NetworkX run once by a separate job ([`jobs/analysis_reference.py`](jobs/analysis_reference.py)) | `networkx_reference` | For NetworkX in the app, only repeatability: the reference runs the same code. For nodeweave at 100k it is independent (6 of 6 agree). |
| 1.5M to 5M | Spark SQL triangle count and components on the Delta tables ([`jobs/analysis_sparksql_reference.py`](jobs/analysis_sparksql_reference.py)) | `spark_sql_crosscheck` | Independent, but only for triangles and components (33 NetworkX rows) |
| 400k to 15M, nodeweave | Run by nodeweave's own benchmark job (not in this repo): Spark SQL triangle count; a shortest-path certificate for BFS (every edge consistent with the distances, every reached node has a neighbor one hop closer); invariants only for components | `spark_sql_crosscheck` or `unverified` | BFS is independently certified at every size. Triangles and clustering are checked (both zero). Components, PageRank and Louvain are unverified. |
| 100k to 5M | nodeweave against NetworkX, computed here by [`graphbench/summarize.py`](graphbench/summarize.py) with the rules above | Agreement | Two independent engines agree in all 47 comparisons. This includes BFS, so NetworkX's BFS matches nodeweave's certified answer. |

### 2.4 Weak checks and what remains unverified

**The data property that weakens checks.** Every size has **zero triangles** and **one connected component** holding every node. So the triangle-count, clustering-coefficient and component checks confirm a trivial answer. They would catch a crash or a gross error, but not a subtle one.

**What remains unverified.**
- NetworkX PageRank, Louvain, BFS and clustering from 1.5M to 5M: 63 rows. Each agrees with nodeweave.
- nodeweave PageRank, Louvain and components from 7M to 15M: no second engine ran there.
- Retrieval: q2 at 3M to 15M, and every query except q5 at 7M to 15M, rest only on engines agreeing.

### 2.5 What "wrong" means, and the status words

**Wrong** means the tool reported success and returned an answer that differs from the source of truth for that row: a different result hash for retrieval, or outside the tolerance for analysis. A loud failure is not "wrong". In the whole benchmark, only one answer is wrong: gsql2rsql's q5, at every size.

Every table in this README and in [`results/SUMMARY.md`](results/SUMMARY.md) uses these words:

| Status | Meaning |
|---|---|
| ok | Completed, and matched its source of truth (tables mark the basis when it is not the reference answer) |
| ok (unverified) | Completed, but no source of truth exists at that size |
| **wrong** | Reported success, but the answer differs from the source of truth |
| error, translate error | Failed loudly: an exception, or Cypher that could not be translated to SQL |
| timeout | The algorithm's own time limit fired |
| OOM, OOM (inferred) | Ran out of memory. Inferred: the process stalled at 99% of the memory limit (see [6. Caveats](#6-caveats)) |
| not run (OOM) | Not attempted: a smaller size already ran out of memory, or the projected memory exceeds the largest app or build driver |
| not conclusive | Stopped by a harness setting, not by the tool, and not rerun. It proves no limit. |

## 3. Retrieval results

### 3.1 Answer

- In-app engines answer local queries in milliseconds, against 0.4 s or more on a warehouse, but stop at 4M (Relate) to 5M (NetworkX) nodes.
- **The Cypher SQL translators** ran every size to 15M on a Small warehouse with no failures; on the **SPARQL 1.1 track**, Ontop completed all 11 sizes to 15M on the 6 supported queries (`q5` unsupported; see [3.6](#36-sparql-11-track-ontop_warehouse)).
- prograph was correct everywhere it could be checked but is slow on path queries. gsql2rsql is fast but returns a wrong answer for unbounded paths and cannot translate one query.

### 3.2 Head-to-head table

**Scale and correctness**

| Tool | Ran on | Sizes tested | All 7 queries checked and correct up to | Wrong answers |
|---|---|---|---|---|
| Relate | Databricks App | 100k to 4M | 2M | none |
| NetworkX | Databricks App | 100k to 5M | 2M | none |
| gsql2rsql | SQL warehouse | 100k to 15M | never: q5 is wrong and q2 does not translate | q5 at every size (42 of 385 rows) |
| prograph | SQL warehouse | 100k to 15M | 2M (every checked answer correct to 4M) | none |

At 3M and 4M, reference answers cover 5 of the 7 queries. Every checked answer from Relate, NetworkX and prograph at those sizes is correct.

**Speed** (warm median: the median of the repeat runs after the first; apps at XLARGE, because app size barely changes speed; warehouses at Small)

| Tool | q6 point lookup, 1M | q4 bounded path, 1M | q3 three-hop sorted, 1M | Largest size | q6 at largest size | q4 at largest size |
|---|---|---|---|---|---|---|
| Relate | 0.2 ms | 157 ms | 95.5 s | 4M | 0.2 ms | 186 ms |
| NetworkX | 0.1 ms | 10 ms | 2.1 ms | 5M | 0.1 ms | 14 ms |
| gsql2rsql | 690 ms | 2.7 s | 1.0 s | 15M | 1.7 s | 3.7 s |
| prograph | 607 ms | 27.2 s | 1.0 s | 15M | 2.0 s | 129 s (50 s on Medium) |

### 3.3 How they stacked up

- **Speed on local queries.** The in-app engines answer point lookups in under a millisecond, and bounded paths in 8 to 14 ms (NetworkX) or 150 to 210 ms (Relate). A warehouse query never costs less than about 0.4 s.
- **Relate's weak spot is whole-graph sorting.** The ordered three-hop query takes 95 s at 1M, against about 1 s on either warehouse.
- **Scale.** The apps hit a wall: Relate because its file cannot be built past 4M on serverless, NetworkX because it fills the 48 GB XLARGE app at 5M. The translators slowed down gradually and never failed.
- **gsql2rsql vs prograph.** gsql2rsql is 10 to 35 times faster on the bounded path query: q4 takes 2.7 s against 27 s at 1M, and 3.7 s against 129 s at 15M. But it silently caps unbounded paths at 10 hops and fails to translate q2. prograph returned the right answer every time one could be checked.

### 3.4 Evidence

![Retrieval at 1M nodes](images/retrieval-1m.png)

<details><summary>Time against graph size, every engine and query</summary>

![Query time by graph size](images/latency-by-size.png)

![Warehouse translators by graph size](images/warehouse-latency-by-size.png)

</details>

Every query at every size and app or warehouse size: [`results/SUMMARY.md`](results/SUMMARY.md#query-track).

### 3.5 Limits

| Tool | What stops it |
|---|---|
| Relate | The `.rl` build runs out of memory at 5M on serverless. 4M does not open on MEDIUM. |
| NetworkX | App memory: about 7 GB per million nodes, 47.7 of 48 GB at 5M on XLARGE |
| gsql2rsql | No limit reached. Time grows slowly. Known issues: the 10-hop cap on unbounded paths and the q2 translation failure. |
| prograph | No limit reached. Path queries are slow. |

Known issues and the memory model per tool: [docs/details.md](docs/details.md#known-issues-by-tool).

### 3.6 SPARQL 1.1 track (`ontop_warehouse`)

Ontop `5.5.0` ran across all **11 dataset sizes (`100k` to `15M`)** on the same **`Small` PRO serverless SQL warehouse** (`serverless=true`, `channel=CHANNEL_NAME_CURRENT`, `min_clusters=1`, `max_clusters=1`) with `SET use_cached_result = false` enforced on every JDBC connection (`result_from_cache=false`, 4 runs per supported query; 286 rows exported in [`results/runs/sparql-scale.jsonl`](results/runs/sparql-scale.jsonl)). `Sparqlify 0.9.8` and `D2RQ 0.8.1` are excluded because neither runs on serverless (see [`docs/sparql-track.md`](docs/sparql-track.md#excluded-engines-sparqlify-098-and-d2rq-081) for details).

- **Completion & `q5` limitation:** Ontop completed every size from `100k` to `15M` for `q1–q4` and `q6–q7` with zero errors or timeouts and matched `prograph`'s answer hash on all 66 `(dataset, query)` pairs. Ontop `5.5.0` has no unbounded property-path support (`OntopUnsupportedInputQueryException`), so `q5_vlp_unbounded` is recorded as `unsupported` at every size (`100k`–`15M`). Because unbounded multi-hop path enumeration is rarely needed in practical graph retrieval (and SPARQL 1.1 property paths only return reachability sets rather than path lengths), this limitation may not matter in practice.
- **Mixed speed vs `gsql2rsql` (15M, `Small` warehouse):** Ontop answers `q2` (`3.08 s`) where `gsql2rsql` fails with a `translate_error`; `gsql2rsql` is faster at `15M` on `q3` (`4.07 s` vs `14.00 s`), `q4` (`3.73 s` vs `8.24 s`), and `q7` (`1.89 s` vs `2.80 s`), and also faster on `q5` (`7.01 s`) though returning a wrong answer (`42` of `385` rows); the two are about even on `q1` (`2.85 s` vs `2.80 s`) and `q6` (`1.67 s` vs `1.75 s`). Ontop outperforms `prograph` by `3x`–`15x` on `q1`, `q2`, and `q4` at `15M`.
- **Agentic context (hypothesis, not a measured result):** The claim that Ontop will likely win in an agentic context—where an agent writes SPARQL against a formal ontology rather than Cypher over property schemas—is an untested **hypothesis**, not a measured result of this benchmark.

**Median end-to-end runtime at `15M` (`Small` PRO serverless warehouse, `result_from_cache=false`):** values show `warm median (all-run median)`; full per-size tables (`100k` to `15M`) are in [`results/SUMMARY.md`](results/SUMMARY.md#sparql-track), [`docs/sparql-track.md`](docs/sparql-track.md#full-serverless-scale-ladder-100k-to-15m-small-warehouse), and [`results/runs/sparql-scale.jsonl`](results/runs/sparql-scale.jsonl).

| Query | `ontop_warehouse` (SPARQL, 4 runs) | `gsql2rsql_warehouse` (Cypher, 2 runs) | `prograph_warehouse` (Cypher, 2 runs) | Answer hash match (`ontop` vs `prograph`) |
|---|---|---|---|---|
| `q1_one_hop` | 2,849 ms (2,855 ms) | 2,801 ms (3,207 ms) | 8,623 ms (8,720 ms) | exact match |
| `q2_topk_then_match` | 3,083 ms (3,085 ms) | translate error | 11.66 s (11.57 s) | exact match |
| `q3_three_hop` | 14.00 s (14.13 s) | 4,067 ms (3,985 ms) | 7,404 ms (7,580 ms) | exact match |
| `q4_vlp_bounded` | 8,236 ms (8,449 ms) | 3,733 ms (4,313 ms) | 129.08 s (127.81 s) | exact match |
| `q5_vlp_unbounded` | unsupported | 7,011 ms (6,935 ms) **wrong (42/385)** | 72.62 s (73.62 s) | – |
| `q6_point_two_hop` | 1,671 ms (1,680 ms) | 1,747 ms (1,734 ms) | 1,984 ms (1,981 ms) | exact match |
| `q7_single_sourced_critical` | 2,799 ms (2,835 ms) | 1,891 ms (1,930 ms) | 1,687 ms (1,760 ms) | exact match |

**Query plan findings (single capture at `15M`, not repeated runs):** captured in [`results/sparql_plan_compare_s15m.json`](results/sparql_plan_compare_s15m.json) via [`jobs/sparql_plan_compare.py`](jobs/sparql_plan_compare.py).
- **`q3_three_hop` disk spill (`11.7 GB`):** Ontop emits `SELECT DISTINCT` over the 4-node join before `ORDER BY ... LIMIT 300`, forcing Photon into a 13-node `PhotonGroupingAgg` across the intermediate join that spills `11,724.8 MB` (`23.3 s` warehouse time), whereas `gsql2rsql` (`8.3 s`) and `prograph` (`15.1 s`) stream straight into `PhotonTopK(300)` with `0` hash aggregates and `0 MB` spill.
- **`q4_vlp_bounded` recursion vs union:** `gsql2rsql` compiles bounded VLP into a `WITH RECURSIVE` (`UnionLoop`) CTE (`2` scans, `6` shuffles, `6.1M` rows read, `10.0 MB` shuffled, `0 MB` spill, `6.8 s`), whereas Ontop expands 1–4 hop paths into a `UNION ALL` tree (`100` scans, `113` shuffles, `418.4M` rows read, `4,600.9 MB` shuffled, `0 MB` spill, `7.8 s`), still far faster than `prograph`'s unpruned union (`392` scans, `583` shuffles, `34.3 GB` shuffled, `78.5 GB` disk spill, `263.8 s`).
- **`q1`, `q2`, `q6`, `q7`:** Ontop projects narrow ID columns rather than full node structs (`169.7 MB` shuffled on `q1` vs `521.5 MB` for `gsql2rsql` and `1,309.8 MB` for `prograph`; `329.7 MB` shuffled and `0` nested-loop joins on `q2` vs `2,080.7 MB` and `4` NLJs for `prograph`). Full per-query plans and metrics are in [`docs/sparql-track.md`](docs/sparql-track.md#query-plan--profile-comparison-at-15m-s15m-small-warehouse).

## 4. Analysis results

### 4.1 Answer

- NetworkX in an XLARGE app is fastest on components, BFS and (from 3M) PageRank, but runs out of memory above 5M.
- nodeweave on serverless Spark is faster on Louvain, triangle count and clustering coefficient from 400k nodes up. It ran all six algorithms at 15M nodes, which no app size can hold for NetworkX.
- The two engines agree in all 47 comparisons from 100k to 5M.

### 4.2 Head-to-head table

Time in seconds. NetworkX: warm median in an XLARGE app. nodeweave: one cold run, including Spark planning and checkpoint writes.

| Algorithm | NetworkX, 1M | nodeweave, 1M | NetworkX, 5M (its largest) | nodeweave, 5M | nodeweave, 15M | Engines agree, 100k to 5M |
|---|---|---|---|---|---|---|
| PageRank | 17.1 | 13.5 | 95.4 | 249.2 | 207.4 | yes, all 8 sizes |
| Connected components | 2.6 | 24.7 | 16.4 | 146.7 | 267.4 | yes, all 8 |
| Louvain | 264.1 | 65.7 | 1,592.5 | 161.8 | 747.5 | yes, 7 (no NetworkX result at 4M) |
| BFS shortest paths | 4.9 | 100.2 | 30.3 | 176.5 | 235.9 | yes, all 8 |
| Triangle count | 14.2 | 8.4 | 87.3 | 38.8 | 47.1 | yes, all 8 |
| Clustering coefficient | 35.5 | 8.1 | 185.3 | 51.6 | 167.7 | yes, all 8 |

### 4.3 How they stacked up

- **NetworkX wins where the graph fits in memory and the algorithm is a traversal:** components and BFS at every size it holds, and PageRank from 3M.
- **nodeweave wins on Louvain, triangle count and clustering coefficient** from 400k up. At 5M its Louvain takes 162 s against 1,593 s for NetworkX.
- **Only nodeweave reaches 15M.** It ran every algorithm there; NetworkX cannot load that graph in any app size.
- **They give the same answers.** All 47 comparisons from 100k to 5M agree under the rules in [2.3](#23-analysis-reference-per-algorithm).

### 4.4 Evidence

![Analysis time by size](images/analysis-by-size.png)

Every algorithm at every size, and the nodeweave vs NetworkX agreement table: [`results/SUMMARY.md`](results/SUMMARY.md#analysis-track).

### 4.5 Limits

**Where each stops.**
- **NetworkX** completes all six algorithms up to 1.5M on MEDIUM, 2M on LARGE and 5M on XLARGE (where Louvain at 4M is not conclusive). It was not run above 5M: at about 5 GB per million nodes at peak (26 GB at 5M), 15M would need about 75 to 80 GB, against 48 GB on XLARGE.
- **nodeweave** completed every algorithm at every size to 15M (62M edges). Each run took 47 s to 12.5 minutes, and its driver process stayed at about 3 GB or less. It hit no limit.

**nodeweave behaviors to know about.** These come from a separate review of the library. None affects these results, because this data has no self-loops, NULL IDs or dangling edges, and its longest shortest path is 23 hops.
- Shortest paths silently treat nodes more than 100 hops away as unreachable. There is no warning and no parameter to change the cap.
- Clustering coefficient (and node similarity) do not drop self-loops, so a self-loop creates false triangles.
- NULL IDs, dangling edges and missing or NULL weights are handled differently by the in-driver fast path and the distributed path, so results can depend on graph size. Input validation is optional and does not check NULL or duplicate IDs.
- Its execution path changes with size: PageRank, components and Louvain run in the driver up to 2M nodes (8.3M edges) and as distributed Spark from 3M (12.4M edges). PageRank goes from 25 s at 2M to 215 s at 3M.

## 5. Where each tool tops out

Largest graph where every setup and query row is ok, per Databricks App size. Status words as in [2.5](#25-what-wrong-means-and-the-status-words); how the statuses were derived: [docs/details.md](docs/details.md#reported-status).

| Tool, track | MEDIUM (8 GB) | LARGE (12 GB) | XLARGE (48 GB) |
|---|---|---|---|
| Relate, retrieval | 2M (3M not conclusive; fails at 4M) | 2M (3M and 4M not conclusive) | 2M (3M and 4M not conclusive) |
| NetworkX, retrieval | 1.5M (fails at 2M) | 2M (fails at 3M) | 5M (largest tried) |
| NetworkX, analysis | 1.5M (fails at 2M) | 2M (fails at 3M) | 5M (4M Louvain not conclusive) |

Outside the apps:
- **gsql2rsql and prograph** (Small SQL warehouse) and **nodeweave** (serverless Spark) had no failure up to 15M, the largest size tried.
- **Ontop** (Small SQL warehouse, SPARQL 1.1) completed all 11 sizes up to 15M on `q1–q4` and `q6–q7`, with `q5` unsupported at every size.
- **Relate** was never tried past 4M, because its `.rl` file could not be built at 5M on serverless.

![Largest graph per app size](images/app-size-ceiling.png)

## 6. Caveats

| Caveat | What it means |
|---|---|
| Weak checks | With zero triangles and one component at every size, the triangle, clustering and component checks confirm trivial answers. |
| Unverified rows | 63 NetworkX analysis rows (1.5M to 5M) have no reference; each agrees with nodeweave. nodeweave's PageRank, Louvain and components from 7M to 15M have no second engine. Retrieval answers from 5M to 15M rest on two translators agreeing (q5 excepted). |
| Self-referential parts | Relate's in-app answers are compared with a reference that Relate also produced; NetworkX's agreement is what makes it a check. NetworkX's analysis reference is NetworkX. |
| Inferred out of memory | 63 app rows that the stall guard recorded as timeouts are reported as OOM (inferred). Memory was at 99.1 to 99.4% of the limit before each stall. The raw status is kept in every row. |
| Harness-limited cells | Six cells are "not conclusive": Relate q2 at 3M and 4M (five app cells, Relate's default 256 MB per-value limit) and XLARGE Louvain at 4M (900 s time limit). None was rerun. |
| Single-run timing | App and warehouse medians come from 1 to 3 warm runs in one session. nodeweave is one cold run per algorithm. Run-to-run noise was not measured. |
| Shared serverless warehouses | Warehouse times depend on serverless capacity that the benchmark does not control, though one client sent one query at a time to a one-cluster warehouse. One sign of noise: at 10M, gsql2rsql's q3 took 4.9 s on Medium and 3.3 s on Small. |
| Different clients | App times are measured inside the app process. Warehouse times are measured from a serverless job in the same workspace, so they include the network round trip. |
| Differing sample sizes | Ontop ran `4` timed runs (`1` cold + `3` warm) per query at every size (`100k–15M`); `gsql2rsql` and `prograph` ran `4` at `100k–400k`, `3` at `1M`, and `2` (`1` cold + `1` warm) at `1.5M–15M`. |
| SPARQL reference checks | `expected_sparql.json` references were built from `pyoxigraph` and verified against `rdflib` where feasible; `q2` and `q3` were verified only by `pyoxigraph` (unindexed `rdflib` BGP joins timed out). |
| Single-capture plans | The `15M` query plan and profile comparison ([`results/sparql_plan_compare_s15m.json`](results/sparql_plan_compare_s15m.json)) is a single capture at `15M`, not repeated runs. |

## 7. How it was run

Everything ran in Databricks:

| Step | Where | What |
|---|---|---|
| Generate | Serverless job | Generated each size into Delta tables. |
| Build | Serverless job | Built the Parquet files, Relate's `.rl` file and the reference answers into a Unity Catalog volume. |
| Retrieval and analysis in apps | Three runner apps (MEDIUM, LARGE, XLARGE) | Loaded those files and ran Relate and NetworkX. An orchestration job started them through trigger files, because jobs cannot call app APIs. |
| Warehouse engines | Serverless job and SQL warehouses | Ran gsql2rsql and prograph (Cypher), plus Ontop on the SPARQL 1.1 track ([docs/sparql-track.md](docs/sparql-track.md)). |
| nodeweave | Separate serverless Spark job, not in this repo | Ran nodeweave. |
| Export | [`scripts/export_final_results.py`](scripts/export_final_results.py), [`scripts/export_sparql_results.py`](scripts/export_sparql_results.py) | Every result row went to Delta; the scripts scrubbed and exported them to `results/runs/`. Every table and chart here is generated from those files. |

```mermaid
flowchart LR
  G["Generate job"] --> D[("Delta tables")]
  D --> B["Build job"] --> V[("Volume: Parquet, .rl, reference answers")]
  V --> A["Runner apps<br/>Relate, NetworkX"]
  D --> W["Warehouse jobs<br/>gsql2rsql, prograph, Ontop"]
  D --> N["nodeweave job"]
  A --> R[("Delta results")]
  W --> R
  N --> R
  R --> F["results/runs/*.jsonl"]
```

Full architecture, results format and repo layout: [docs/architecture.md](docs/architecture.md).

## 8. Reproduce and cleanup

| Need | Where |
|---|---|
| Deploy, run every job, export, chart and scan | [docs/architecture.md, Reproduce](docs/architecture.md#reproduce) |
| Remove every workspace resource | [docs/architecture.md, Cleanup](docs/architecture.md#cleanup) |
| Method, memory model, known issues, lessons, which option when | [docs/details.md](docs/details.md) |
| Every table for every size | [results/SUMMARY.md](results/SUMMARY.md) |
| SPARQL 1.1 track & open-source feasibility | [docs/sparql-track.md](docs/sparql-track.md), [docs/sparql-feasibility.md](docs/sparql-feasibility.md) |
| Original laptop benchmark (this repo was seeded from [chris-messer/relate-vs-networkx-benchmarks](https://github.com/chris-messer/relate-vs-networkx-benchmarks)) | [laptop_baseline/README.md](laptop_baseline/README.md) |

nodeweave's runs cannot be reproduced from this repo: it is proprietary and its benchmark job is not published.
