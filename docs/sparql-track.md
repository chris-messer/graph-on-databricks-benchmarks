# SPARQL 1.1 Equivalent Track

The SPARQL track asks the **same effective retrieval questions** as the Cypher track in [`benchmarks/spec.yaml`](../benchmarks/spec.yaml) (`spec_version: "1.1"`). Equivalence is defined by the **question and its expected answer** (same columns, normalization rules, and expected-answer sets), not by surface syntax.

- [Faithful RDF 1.1 Graph Model](#faithful-rdf-11-graph-model)
- [Queries: Question, Cypher vs SPARQL, and Semantics](#queries-question-cypher-vs-sparql-and-semantics)
- [Expressibility vs Tool Support](#expressibility-vs-tool-support)
- [Standalone Reference Verification](#standalone-reference-verification)
- [Expected Answers and Derivation](#expected-answers-and-derivation)

## Faithful RDF 1.1 Graph Model

All node and edge properties from the Delta tables ([`graphbench/graph_schema.py`](../graphbench/graph_schema.py)) are preserved without loss in standard RDF 1.1:

- **Namespace:** `sc:` = `http://graphbench.databricks.com/supply-chain#`
- **Nodes:** Every node `n` has IRI `sc:node/{id}`, class triple `rdf:type sc:<Label>`, `sc:id`, `sc:name`, and all typed XSD properties (`xsd:string`, `xsd:integer`, `xsd:double`, `xsd:boolean`) of its label (6 labels, 21 property columns).
- **Hybrid Edges (Direct + Reified):**
  - **Direct binary predicates** `sc:node/{src} sc:<TYPE> sc:node/{dst}` for all 7 edge types (`SUPPLIES`, `SUPPLIES_TO`, `USED_IN`, `MADE_AT`, `SHIPS_TO`, `SERVES`, `ORDERS`), enabling concise 1-hop/multi-hop joins and SPARQL 1.1 property paths.
  - **Reified edge nodes** `sc:edge/{TYPE}/{src}/{dst}` with `rdf:type sc:<TYPE>_Edge`, `sc:edgeSrc`, `sc:edgeDst`, and every edge property across all 7 edge types (for example `sc:units_ytd` on `ORDERS_Edge`, used in `q2_topk_then_match`).
  - `(src, type, dst)` is verified unique (`0` duplicates at `poc` and `s100k`), making `sc:edge/{TYPE}/{src}/{dst}` deterministic and injective.
- **Why reification instead of RDF-star or named graphs:** RDF-star (`<< s p o >>`) is outside SPARQL 1.1 and unsupported in W3C R2RML / Ontop 5.5.0; named graphs require wrapping every edge-property lookup in `GRAPH ?g` patterns and map awkwardly in OBDA/R2RML. See [`mappings/README.md`](../mappings/README.md), [`mappings/supply_chain.obda.tmpl`](../mappings/supply_chain.obda.tmpl), and [`mappings/supply_chain.r2rml.ttl.tmpl`](../mappings/supply_chain.r2rml.ttl.tmpl).

## Queries: Question, Cypher vs SPARQL, and Semantics

### `q1_one_hop` — `exact`

> **Question:** Which supplier-part pairs are connected by a `SUPPLIES` relationship, returning the first 300 supplier and part nodes ordered by supplier ID then part ID?

- **Cypher:**
  ```cypher
  MATCH (s:Supplier)-[:SUPPLIES]->(p:Part)
  RETURN s, p ORDER BY s.id, p.id LIMIT 300
  ```
- **SPARQL:**
  ```sparql
  PREFIX sc: <http://graphbench.databricks.com/supply-chain#>
  SELECT ?s ?p WHERE {
    ?s a sc:Supplier ; sc:id ?s_id ; sc:SUPPLIES ?p .
    ?p a sc:Part ; sc:id ?p_id .
  }
  ORDER BY ?s_id ?p_id
  LIMIT 300
  ```
- **Equivalence note:** `graphbench/normalize.py` maps both Cypher node maps and RDF `#node/<id>` IRIs to the same `id` string. Because `(src, type, dst)` is unique, SPARQL BGP joins produce the exact 300 pairs.

### `q2_topk_then_match` — `exact`

> **Question:** Who are the top 10 customers by total year-to-date units ordered (ties broken by customer ID), and what are all of their product orders alongside each customer, order edge, product, and total units ordered (ordered by total units descending, limit 300)?

- **Cypher:**
  ```cypher
  MATCH (c:Customer)-[o:ORDERS]->(:Product)
  WITH c, sum(o.units_ytd) AS total_units
  ORDER BY total_units DESC, c.id LIMIT 10
  MATCH (c)-[o2:ORDERS]->(p:Product)
  RETURN c, o2, p, total_units
  ORDER BY total_units DESC LIMIT 300
  ```
- **SPARQL:**
  ```sparql
  PREFIX sc: <http://graphbench.databricks.com/supply-chain#>
  SELECT ?c ?o2 ?p ?total_units WHERE {
    {
      SELECT ?c (SUM(?u) AS ?total_units) WHERE {
        ?o a sc:ORDERS_Edge ;
           sc:edgeSrc ?c ;
           sc:edgeDst ?prod ;
           sc:units_ytd ?u .
        ?c a sc:Customer ; sc:id ?cid .
        ?prod a sc:Product .
      }
      GROUP BY ?c ?cid
      ORDER BY DESC(?total_units) ?cid
      LIMIT 10
    }
    ?o2 a sc:ORDERS_Edge ;
        sc:edgeSrc ?c ;
        sc:edgeDst ?p .
    ?p a sc:Product .
  }
  ORDER BY DESC(?total_units)
  LIMIT 300
  ```
- **Equivalence note:** The reified `sc:ORDERS_Edge` node preserves `o2` and `units_ytd`, and the SPARQL 1.1 `SELECT` subquery mirrors Cypher's `WITH ... ORDER BY ... LIMIT 10` pipeline exactly.

### `q3_three_hop` — `exact`

> **Question:** What are the first 300 four-node chains from supplier to supplied part to product to ordering customer, returning their four IDs in lexicographical order?

- **Cypher:**
  ```cypher
  MATCH (s:Supplier)-[:SUPPLIES]->(pt:Part)-[:USED_IN]->(pr:Product)<-[:ORDERS]-(c:Customer)
  RETURN s.id AS supplier_id, pt.id AS part_id, pr.id AS product_id, c.id AS customer_id
  ORDER BY supplier_id, part_id, product_id, customer_id
  LIMIT 300
  ```
- **SPARQL:**
  ```sparql
  PREFIX sc: <http://graphbench.databricks.com/supply-chain#>
  SELECT ?supplier_id ?part_id ?product_id ?customer_id WHERE {
    ?s a sc:Supplier ; sc:id ?supplier_id ; sc:SUPPLIES ?pt .
    ?pt a sc:Part ; sc:id ?part_id ; sc:USED_IN ?pr .
    ?pr a sc:Product ; sc:id ?product_id .
    ?c a sc:Customer ; sc:id ?customer_id ; sc:ORDERS ?pr .
  }
  ORDER BY ?supplier_id ?part_id ?product_id ?customer_id
  LIMIT 300
  ```
- **Equivalence note:** Disjoint endpoint types (`Supplier`, `Part`, `Product`, `Customer`) and unique `(src, type, dst)` edges mean Cypher relationship isomorphism and SPARQL BGP join semantics match row for row.

### `q4_vlp_bounded` — `exact`

> **Question:** Which distinct parts are reachable within 1 to 4 undirected hops of plant `PLT-01` across any relationship type, sorted by part ID?

- **Cypher:**
  ```cypher
  MATCH path = (pl:Plant {id: 'PLT-01'})-[*1..4]-(pt:Part)
  RETURN DISTINCT pt.id AS part_id
  ORDER BY part_id
  ```
- **SPARQL:**
  ```sparql
  PREFIX sc: <http://graphbench.databricks.com/supply-chain#>
  SELECT DISTINCT ?part_id WHERE {
    ?pl a sc:Plant ; sc:id "PLT-01" .
    { ?pl STEP ?pt . }
    UNION { ?pl STEP/STEP ?pt . }
    UNION { ?pl STEP/STEP/STEP ?pt . }
    UNION { ?pl STEP/STEP/STEP/STEP ?pt . }
    ?pt a sc:Part ; sc:id ?part_id .
  }
  ORDER BY ?part_id
  ```
  where `STEP` is `(sc:SUPPLIES|^sc:SUPPLIES|sc:SUPPLIES_TO|^sc:SUPPLIES_TO|sc:USED_IN|^sc:USED_IN|sc:MADE_AT|^sc:MADE_AT|sc:SHIPS_TO|^sc:SHIPS_TO|sc:SERVES|^sc:SERVES|sc:ORDERS|^sc:ORDERS)`.
- **VLP semantics note:** SPARQL 1.1 lacks bounded `{1,4}` quantifiers, so bounded reachability is expanded as a 4-branch `UNION`. Although `/` property-path concatenation can backtrack across the same edge within `<= 4` steps, any backtracking walk from `PLT-01` to a `Part` contracts to a simple edge-disjoint walk of `<= 4` steps (and `Plant != Part`, so 0-hop self-returns cannot match `?pt a sc:Part`). Therefore, under `SELECT DISTINCT ?part_id`, the returned set is exact (`312` rows at `poc`, `1,161` rows at `s100k`).

### `q5_vlp_unbounded` — `approximate`

> **Question:** Which nodes are reachable from plant `PLT-01` along undirected `MADE_AT` paths of unbounded length, returning every simple-edge path's destination node ID and hop length (or, in SPARQL 1.1's reachable-set approximation, the distinct reachable node IDs excluding `PLT-01`)?

- **Cypher:**
  ```cypher
  MATCH path = (pl:Plant {id: 'PLT-01'})-[:MADE_AT*]-(x)
  RETURN x.id AS node_id, length(path) AS hops
  ORDER BY hops, node_id
  ```
- **SPARQL:**
  ```sparql
  PREFIX sc: <http://graphbench.databricks.com/supply-chain#>
  SELECT DISTINCT ?node_id WHERE {
    ?pl a sc:Plant ; sc:id "PLT-01" .
    ?pl (sc:MADE_AT|^sc:MADE_AT)+ ?x .
    ?x sc:id ?node_id .
    FILTER(?x != ?pl)
  }
  ORDER BY ?node_id
  ```
- **Why `approximate` (and why the exact `(node_id, hops)` multiset is `not expressible in SPARQL 1.1`):**
  1. Cypher binds a `path` variable and computes `length(path)` under **relationship isomorphism** (each edge traversed at most once per path), producing **385 `(node_id, hops)` rows** (140 distinct `(node_id, hops)` pairs, up to 23 hops, over 45 destination nodes). Because `PLT-01` lies on no simple cycle in the undirected `MADE_AT` component (46 nodes, 48 edges), Cypher never returns `PLT-01`.
  2. Returning `(node_id, hops)` with path multiplicity for an unbounded variable-length traversal is **not expressible in SPARQL 1.1**: property paths (`+` / `*`) evaluate under **set reachability** semantics and expose neither path variables nor `length(path)`.
  3. Expressing the closest valid SPARQL 1.1 equivalent—the set of reachable node IDs—makes the query **`approximate`**. Without `FILTER(?x != ?pl)`, `(sc:MADE_AT|^sc:MADE_AT)+` would also return `PLT-01` via a trivial 2-step edge-reusing walk (`PLT-01 <- Product -> PLT-01`). With `FILTER(?x != ?pl)`, SPARQL 1.1 returns the exact **45 distinct reachable destination node IDs** at every scale (`poc` through `15M`).
  4. Because the answer shape changes (`45` `node_id` rows vs `385` `(node_id, hops)` rows), `expected.json` is kept untouched and a separate [`benchmarks/expected_sparql_q5.json`](../benchmarks/expected_sparql_q5.json) / `data/<dataset>/expected_sparql.json` is generated.

### `q6_point_two_hop` — `exact`

> **Question:** Which distinct suppliers supply parts used in product `PRD-001`, returning their supplier IDs sorted?

- **Cypher:**
  ```cypher
  MATCH (pr:Product {id: 'PRD-001'})<-[:USED_IN]-(pt:Part)<-[:SUPPLIES]-(s:Supplier)
  RETURN DISTINCT s.id AS supplier_id
  ORDER BY supplier_id
  ```
- **SPARQL:**
  ```sparql
  PREFIX sc: <http://graphbench.databricks.com/supply-chain#>
  SELECT DISTINCT ?supplier_id WHERE {
    ?pr a sc:Product ; sc:id "PRD-001" .
    ?pt a sc:Part ; sc:USED_IN ?pr .
    ?s a sc:Supplier ; sc:SUPPLIES ?pt ; sc:id ?supplier_id .
  }
  ORDER BY ?supplier_id
  ```
- **Equivalence note:** Exact match (`19` rows at `poc` and `s100k`).

### `q7_single_sourced_critical` — `exact`

> **Question:** Which critical parts (`critical = true`) are supplied by exactly one supplier, returning their part IDs sorted?

- **Cypher:**
  ```cypher
  MATCH (s:Supplier)-[:SUPPLIES]->(pt:Part)
  WHERE pt.critical = true
  WITH pt, count(s) AS suppliers
  WHERE suppliers = 1
  RETURN pt.id AS part_id
  ORDER BY part_id
  ```
- **SPARQL:**
  ```sparql
  PREFIX sc: <http://graphbench.databricks.com/supply-chain#>
  SELECT ?part_id WHERE {
    ?s a sc:Supplier ; sc:SUPPLIES ?pt .
    ?pt a sc:Part ; sc:id ?part_id ; sc:critical true .
  }
  GROUP BY ?pt ?part_id
  HAVING (COUNT(?s) = 1)
  ORDER BY ?part_id
  ```
- **Equivalence note:** Exact match using typed boolean literal `true` (`xsd:boolean`) and `GROUP BY` + `HAVING (COUNT(?s) = 1)` (`5` rows at `poc`, `624` rows at `s100k`).

## Expressibility vs Tool Support

Language expressibility and tool execution support are tracked separately: a tool failing an `exact` SPARQL 1.1 query is a **tool limitation**, not a language gap.

| Query | Language Expressibility (SPARQL 1.1) | `pyoxigraph 0.5.14` (ref) | `rdflib 7.6.0` (ref, `poc`) | `Ontop 5.5.0` (Databricks SQL) | `Sparqlify 0.9.8` | `D2RQ 0.8.1` |
|---|---|---|---|---|---|---|
| `q1_one_hop` | `exact` | supported (`ok`) | supported (`ok`) | supported (`ok`) | fails (0 rows / no SQL emitted) | not runnable |
| `q2_topk_then_match` | `exact` | supported (`ok`) | slow (unindexed BGP >30 s) | supported (`ok`) | fails (view candidate error) | not runnable |
| `q3_three_hop` | `exact` | supported (`ok`) | slow (unindexed BGP >30 s) | supported (`ok`) | fails (0 rows / no SQL emitted) | not runnable |
| `q4_vlp_bounded` | `exact` | supported (`ok`) | supported (`ok`, 31 s) | supported (`ok`, 28.6 KB UNION SQL) | fails (`InvocationTargetException`) | not runnable |
| `q5_vlp_unbounded` | `approximate` (reachable node set, no hops/multiplicity) | supported (`ok`) | supported (`ok`) | **unsupported** (`ArbitraryLengthPath` not translated) | fails (`No enum constant OpSequence`) | not runnable |
| `q6_point_two_hop` | `exact` | supported (`ok`) | supported (`ok`) | supported (`ok`) | fails (0 rows / no SQL emitted) | not runnable |
| `q7_single_sourced_critical` | `exact` | supported (`ok`) | supported (`ok`) | supported (`ok`) | fails (view candidate error) | not runnable |

### Excluded Engines: `Sparqlify 0.9.8` and `D2RQ 0.8.1`

Both Sparqlify and D2RQ were evaluated in Step 1 ([`docs/sparql-feasibility.md`](sparql-feasibility.md)) and excluded from the serverless scale analysis because neither can execute SPARQL queries against Databricks Serverless SQL Warehouses:

- **`Sparqlify 0.9.8` (`org.aksw.sparqlify:sparqlify-core`):**
  - *What was tried:* Resolved the 302-dependency `sparqlify-core` graph via Maven (the standalone CLI distribution is frozen at `0.8.4`), registered Databricks JDBC (`1.0.7-oss` and `2.7.3`) against `SqlBackendRegistry`, forced the `HIVE` SQL backend because `SqlBackendRegistry.apply("SparkSQL")` returns `null`, and added a `DataSource`/`Connection` proxy shim making `rollback()`, `commit()`, and `setAutoCommit(false)` no-ops so schema type inspection could proceed.
  - *What was observed:* Without the shim, it crashes immediately on `conn.rollback()` under both Databricks JDBC drivers (`DatabricksSQLFeatureNotImplementedException` / `Cannot use rollback while Connection is in auto-commit mode`). Behind the shim, `LIMIT 1` schema inspection ran, after which `q2` and `q7` failed with `IllegalStateException: Could not decide on a best match from a set of candidates: []`, `q4` failed with `InvocationTargetException`, `q5` failed with `IllegalArgumentException: No enum constant Ops.OpSequence`, and `q1`, `q3`, and `q6` returned `0` rows silently without issuing any SQL to Databricks (view-candidate matching failure on string-typed `uri()` mappings).
  - *Why excluded:* Unmaintained (`SqlBackendRegistry` has no SparkSQL/Databricks dialect), requires transaction-control APIs unsupported by Databricks SQL autocommit JDBC, and cannot compile or execute any of the 7 benchmark queries.
- **`D2RQ 0.8.1` (`2012-06-22`):**
  - *What was tried:* Checked Maven Central coordinates, upstream GitHub/SourceForge release archives, and source compilation with OpenJDK 17.
  - *What was observed:* No Maven artifacts exist for `0.8.1`, upstream download links return HTTP 404, `ant` is absent from the build environment, `build.xml` targets `-source 1.5 -target 1.5` (rejected by modern JDK `javac`), and the codebase only implements legacy `Vendor.SQL92`, MySQL, PostgreSQL, Oracle, SQL Server, and HSQLDB dialects.
  - *Why excluded:* Archived (`2015-03-17` last commit), unbuildable on modern JDK 17+ runtimes, and lacks any SparkSQL/Databricks SQL dialect or JDBC support.

## Standalone Reference Verification

[`scripts/build_sparql_expected.py`](../scripts/build_sparql_expected.py) loads the Parquet node/edge datasets directly into an in-memory RDF 1.1 store (`pyoxigraph 0.5.14` and `rdflib 7.6.0` on `poc`) and validates every SPARQL query against the expected answers **before** any SQL translator is involved:

- **`poc` (814 nodes, 3,226 edges -> 26,310 RDF triples):**
  - `pyoxigraph 0.5.14`: `q1` (300 rows, `8.3 ms`), `q2` (70 rows, `5.9 ms`), `q3` (300 rows, `62.7 ms`), `q4` (312 rows, `90.2 ms`), `q5` (45 rows, `0.8 ms`), `q6` (19 rows, `0.4 ms`), `q7` (5 rows, `0.4 ms`) — **7/7 `correct=True`**.
  - `rdflib 7.6.0`: `q1` (`220.8 ms`), `q4` (`31,384 ms`), `q5` (`6.7 ms`), `q6` (`89.8 ms`), `q7` (`21.8 ms`) all **`correct=True`** (`q2`/`q3` skipped in rdflib due to unindexed pure-Python BGP join ordering).
- **`s100k` (100,506 nodes, 415,481 edges -> 3,364,428 RDF triples):**
  - `pyoxigraph 0.5.14`: `q1` (300 rows, `385.8 ms`), `q2` (78 rows, `805.7 ms`), `q3` (300 rows, `29,190.6 ms`), `q4` (1,161 rows, `296.5 ms`), `q5` (45 rows, `1.4 ms`), `q6` (19 rows, `0.3 ms`), `q7` (624 rows, `47.5 ms`) — **7/7 `correct=True`**.

## Full Serverless Scale Ladder (100k to 15M, `Small` Warehouse)

Exported to [`results/runs/sparql-scale.jsonl`](../results/runs/sparql-scale.jsonl) (286 rows across all 11 sizes, superseding the initial `s100k` smoke export in [`results/runs/sparql-smoke.jsonl`](../results/runs/sparql-smoke.jsonl)) from [`jobs/sparql_bench.py`](../jobs/sparql_bench.py).

- **Constant warehouse configuration (matched to Cypher `Small` runs in [`results/runs/warehouse-scale.jsonl`](../results/runs/warehouse-scale.jsonl)):** `Small` Serverless SQL warehouse (`warehouse_type="PRO"`, `serverless=true`, `channel="CHANNEL_NAME_CURRENT"`, `min_clusters=1`, `max_clusters=1`, `engine_version="4.2.0"`, `timeout_s=600`), with `SET use_cached_result = false` enforced on every JDBC connection and `result_from_cache=false` verified on every row.
- **Run counts:** `ontop_warehouse` ran 4 timed runs (`1 cold + 3 warm`) per supported query at every size; `gsql2rsql_warehouse` and `prograph_warehouse` in `warehouse-scale.jsonl` ran 4 runs at `100k–400k`, 3 at `1M`, and 2 (`1 cold + 1 warm`) at `1.5M–15M`.
- **Coverage & correctness:** `ontop_warehouse` completed all 11 sizes (`s100k` through `s15m`) for `q1–q4, q6–q7` with zero errors or timeouts, and returned the **exact same `result_hash` as `prograph_warehouse` on all 66 `(dataset, query)` pairs** (100% agreement from `100k` to `15M`; `correct=True` against `expected_sparql` through `4M` and `agrees_with_prograph` at `5M`).
- **`q5_vlp_unbounded` status:** Recorded as `unsupported` (`OntopUnsupportedInputQueryException`) at **all 11 sizes (`100k` to `15M`)**; the SPARQL `q5` formulation is `approximate` (45-node reachability set vs Cypher's 385 simple-edge `(node_id, hops)` paths) and is not compared as equivalent.

### Median End-to-End Runtime (`warm / all-run`) Across All 11 Sizes (`Small` Warehouse)

Values show `warm median (all-run median)` `e2e_ms` (`ms` unless marked `s`).

| Size | Query | `ontop_warehouse` | `gsql2rsql_warehouse` | `prograph_warehouse` | Answer Hash Match |
|---|---|---|---|---|---|
| **100k** | `q1` | **433 ms** (455 ms) | 435 ms (439 ms) | 1,304 ms (1,304 ms) | exact match |
| **100k** | `q2` | **660 ms** (688 ms) | translate error | 2,388 ms (2,392 ms) | exact match |
| **100k** | `q3` | 983 ms (1,000 ms) | 645 ms (647 ms) | **587 ms** (590 ms) | exact match |
| **100k** | `q4` | 2,633 ms (2,685 ms) | **2,187 ms** (2,212 ms) | 19.21 s (19.32 s) | exact match |
| **100k** | `q5` | unsupported | 3,336 ms (3,343 ms) **wrong** | **27.15 s** (27.17 s) | – |
| **100k** | `q6` | 716 ms (745 ms) | 622 ms (619 ms) | **515 ms** (518 ms) | exact match |
| **100k** | `q7` | **387 ms** (400 ms) | 447 ms (468 ms) | 562 ms (608 ms) | exact match |
| **400k** | `q1` | 608 ms (631 ms) | **523 ms** (559 ms) | 1,271 ms (1,283 ms) | exact match |
| **400k** | `q2` | **969 ms** (972 ms) | translate error | 2,509 ms (2,505 ms) | exact match |
| **400k** | `q3` | 1,363 ms (1,366 ms) | 778 ms (802 ms) | **768 ms** (763 ms) | exact match |
| **400k** | `q4` | 3,282 ms (3,342 ms) | **2,430 ms** (2,470 ms) | 21.75 s (21.64 s) | exact match |
| **400k** | `q5` | unsupported | 3,801 ms (3,957 ms) **wrong** | **32.25 s** (32.27 s) | – |
| **400k** | `q6` | 717 ms (733 ms) | 686 ms (693 ms) | **586 ms** (588 ms) | exact match |
| **400k** | `q7` | **496 ms** (505 ms) | 539 ms (558 ms) | 731 ms (739 ms) | exact match |
| **1M** | `q1` | 794 ms (829 ms) | **607 ms** (662 ms) | 1,509 ms (1,521 ms) | exact match |
| **1M** | `q2` | **1,465 ms** (1,514 ms) | translate error | 2,582 ms (2,623 ms) | exact match |
| **1M** | `q3` | 1,340 ms (1,366 ms) | 1,026 ms (1,021 ms) | **1,012 ms** (908 ms) | exact match |
| **1M** | `q4` | 4,021 ms (4,062 ms) | **2,656 ms** (2,693 ms) | 27.16 s (26.94 s) | exact match |
| **1M** | `q5` | unsupported | 4,193 ms (4,288 ms) **wrong** | **36.54 s** (36.61 s) | – |
| **1M** | `q6` | 868 ms (891 ms) | 690 ms (710 ms) | **607 ms** (625 ms) | exact match |
| **1M** | `q7` | 769 ms (775 ms) | **671 ms** (675 ms) | 743 ms (746 ms) | exact match |
| **1.5M** | `q1` | 977 ms (988 ms) | **553 ms** (684 ms) | 1,791 ms (1,787 ms) | exact match |
| **1.5M** | `q2` | **1,749 ms** (1,753 ms) | translate error | 2,854 ms (2,895 ms) | exact match |
| **1.5M** | `q3` | 1,707 ms (1,719 ms) | 1,025 ms (1,044 ms) | **1,001 ms** (1,048 ms) | exact match |
| **1.5M** | `q4` | 4,518 ms (4,645 ms) | **2,684 ms** (2,871 ms) | 32.62 s (31.68 s) | exact match |
| **1.5M** | `q5` | unsupported | 3,930 ms (4,049 ms) **wrong** | **35.57 s** (36.05 s) | – |
| **1.5M** | `q6` | 1,022 ms (1,042 ms) | 746 ms (736 ms) | **663 ms** (686 ms) | exact match |
| **1.5M** | `q7` | 905 ms (939 ms) | **681 ms** (743 ms) | 808 ms (820 ms) | exact match |
| **2M** | `q1` | 843 ms (847 ms) | **604 ms** (729 ms) | 1,922 ms (1,930 ms) | exact match |
| **2M** | `q2` | **1,931 ms** (1,974 ms) | translate error | 2,968 ms (2,984 ms) | exact match |
| **2M** | `q3` | 1,955 ms (2,190 ms) | 1,410 ms (1,365 ms) | **1,335 ms** (1,334 ms) | exact match |
| **2M** | `q4` | 4,834 ms (4,845 ms) | **2,839 ms** (2,993 ms) | 36.38 s (36.73 s) | exact match |
| **2M** | `q5` | unsupported | 3,905 ms (4,086 ms) **wrong** | **37.24 s** (37.44 s) | – |
| **2M** | `q6` | 1,089 ms (1,125 ms) | 796 ms (788 ms) | **787 ms** (798 ms) | exact match |
| **2M** | `q7` | 1,175 ms (1,206 ms) | **738 ms** (780 ms) | 930 ms (961 ms) | exact match |
| **3M** | `q1` | 881 ms (884 ms) | **810 ms** (899 ms) | 2,216 ms (2,162 ms) | exact match |
| **3M** | `q2` | **2,107 ms** (2,116 ms) | translate error | 3,363 ms (3,377 ms) | exact match |
| **3M** | `q3` | 2,482 ms (2,554 ms) | **1,460 ms** (1,418 ms) | 1,690 ms (1,712 ms) | exact match |
| **3M** | `q4` | 5,779 ms (6,038 ms) | **3,090 ms** (3,308 ms) | 41.14 s (41.49 s) | exact match |
| **3M** | `q5` | unsupported | 4,128 ms (4,388 ms) **wrong** | **36.60 s** (36.52 s) | – |
| **3M** | `q6` | 1,170 ms (1,197 ms) | 859 ms (857 ms) | **814 ms** (853 ms) | exact match |
| **3M** | `q7` | 1,255 ms (1,276 ms) | **804 ms** (793 ms) | 953 ms (923 ms) | exact match |
| **4M** | `q1` | 951 ms (960 ms) | **911 ms** (977 ms) | 2,430 ms (2,419 ms) | exact match |
| **4M** | `q2` | **2,272 ms** (2,280 ms) | translate error | 3,968 ms (3,915 ms) | exact match |
| **4M** | `q3` | 4,211 ms (4,192 ms) | **1,577 ms** (1,589 ms) | 2,573 ms (2,436 ms) | exact match |
| **4M** | `q4` | 5,885 ms (6,295 ms) | **2,853 ms** (3,222 ms) | 51.28 s (52.96 s) | exact match |
| **4M** | `q5` | unsupported | 4,431 ms (4,500 ms) **wrong** | **37.99 s** (37.75 s) | – |
| **4M** | `q6` | 1,326 ms (1,339 ms) | 902 ms (920 ms) | **891 ms** (856 ms) | exact match |
| **4M** | `q7` | 1,396 ms (1,408 ms) | 1,067 ms (1,130 ms) | **928 ms** (940 ms) | exact match |
| **5M** | `q1` | **962 ms** (982 ms) | 997 ms (1,140 ms) | 2,764 ms (2,706 ms) | exact match |
| **5M** | `q2` | **2,389 ms** (2,392 ms) | translate error | 3,867 ms (3,882 ms) | exact match |
| **5M** | `q3` | 5,440 ms (5,261 ms) | **1,959 ms** (1,733 ms) | 2,688 ms (2,702 ms) | exact match |
| **5M** | `q4` | 7,169 ms (7,193 ms) | **2,894 ms** (3,006 ms) | 57.34 s (57.79 s) | exact match |
| **5M** | `q5` | unsupported | 4,329 ms (4,386 ms) **wrong** | **54.70 s** (50.84 s) | – |
| **5M** | `q6` | 1,320 ms (1,324 ms) | **906 ms** (915 ms) | 1,129 ms (1,134 ms) | exact match |
| **5M** | `q7` | 1,370 ms (1,375 ms) | **1,210 ms** (1,186 ms) | 1,369 ms (1,333 ms) | exact match |
| **7M** | `q1` | **970 ms** (988 ms) | 1,939 ms (2,227 ms) | 5,604 ms (5,785 ms) | exact match |
| **7M** | `q2` | **2,325 ms** (2,339 ms) | translate error | 8,421 ms (8,483 ms) | exact match |
| **7M** | `q3` | 6,453 ms (6,608 ms) | **2,291 ms** (2,325 ms) | 3,820 ms (3,823 ms) | exact match |
| **7M** | `q4` | 8,783 ms (8,900 ms) | **3,518 ms** (4,000 ms) | 67.77 s (69.47 s) | exact match |
| **7M** | `q5` | unsupported | 6,243 ms (6,330 ms) **wrong** | **63.48 s** (64.72 s) | – |
| **7M** | `q6` | 1,393 ms (1,392 ms) | 1,547 ms (1,601 ms) | **1,295 ms** (1,268 ms) | exact match |
| **7M** | `q7` | 1,641 ms (1,700 ms) | 1,427 ms (1,442 ms) | **1,397 ms** (1,433 ms) | exact match |
| **10M** | `q1` | **1,115 ms** (1,126 ms) | 2,358 ms (2,843 ms) | 7,239 ms (7,419 ms) | exact match |
| **10M** | `q2` | **2,659 ms** (2,681 ms) | translate error | 11.02 s (11.12 s) | exact match |
| **10M** | `q3` | 11.72 s (11.00 s) | **3,289 ms** (3,250 ms) | 5,334 ms (5,150 ms) | exact match |
| **10M** | `q4` | 11.87 s (11.98 s) | **3,805 ms** (4,367 ms) | 92.19 s (94.34 s) | exact match |
| **10M** | `q5` | unsupported | 6,899 ms (6,840 ms) **wrong** | **66.31 s** (67.22 s) | – |
| **10M** | `q6` | 1,505 ms (1,516 ms) | 1,745 ms (1,733 ms) | **1,354 ms** (1,361 ms) | exact match |
| **10M** | `q7` | 2,009 ms (2,065 ms) | 1,631 ms (1,722 ms) | **1,463 ms** (1,490 ms) | exact match |
| **15M** | `q1` | 2,849 ms (2,855 ms) | **2,801 ms** (3,207 ms) | 8,623 ms (8,720 ms) | exact match |
| **15M** | `q2` | **3,083 ms** (3,085 ms) | translate error | 11.66 s (11.57 s) | exact match |
| **15M** | `q3` | 14.00 s (14.13 s) | **4,067 ms** (3,985 ms) | 7,404 ms (7,580 ms) | exact match |
| **15M** | `q4` | 8,236 ms (8,449 ms) | **3,733 ms** (4,313 ms) | 129.08 s (127.81 s) | exact match |
| **15M** | `q5` | unsupported | 7,011 ms (6,935 ms) **wrong** | **72.62 s** (73.62 s) | – |
| **15M** | `q6` | **1,671 ms** (1,680 ms) | 1,747 ms (1,734 ms) | 1,984 ms (1,981 ms) | exact match |
| **15M** | `q7` | 2,799 ms (2,835 ms) | 1,891 ms (1,930 ms) | **1,687 ms** (1,760 ms) | exact match |

## Query Plan & Profile Comparison at `15M` (`s15m`, `Small` Warehouse)

[`jobs/sparql_plan_compare.py`](../jobs/sparql_plan_compare.py) captured generated SQL, `EXPLAIN FORMATTED` physical plans, and Databricks SQL warehouse `QueryMetrics` (`result_from_cache = false`) for `ontop_warehouse`, `gsql2rsql_warehouse`, and `prograph_warehouse` on the same `Small` PRO serverless warehouse at `s15m` ([`results/sparql_plan_compare_s15m.json`](../results/sparql_plan_compare_s15m.json)):

| Query | Engine | Warehouse `total_time_ms` | SQL chars | Scans | Shuffles | Joins (`BHJ / SHJ / SMJ / NLJ`) | `GroupingAgg` / `Union` | Rows Read | Data Read | Network Sent | Disk Spill | Recursive CTE |
|---|---|---:|---:|---:|---:|---|---|---:|---:|---:|---:|---|
| `q1` | **`ontop_warehouse`** | **3,128** | 345 | 3 | 5 | `0 / 2 / 0 / 0` | `5 / 0` | 21.3M | 55.6 MB | **169.7 MB** | 0 MB | no |
| `q1` | `gsql2rsql_warehouse` | 4,387 | 8,601 | 3 | 5 | `0 / 2 / 0 / 0` | `0 / 0` | 21.3M | 212.0 MB | 521.5 MB | 0 MB | no |
| `q1` | `prograph_warehouse` | 9,824 | 38,488 | 3 | 7 | `0 / 2 / 0 / 2` | `4 / 0` | 44.4M | 219.3 MB | 1,309.8 MB | 0 MB | no |
| `q2` | **`ontop_warehouse`** | **3,053** | 844 | 5 | 9 | `2 / 2 / 0 / 0` | `12 / 0` | 70.7M | 224.8 MB | **329.7 MB** | 0 MB | no |
| `q2` | `gsql2rsql_warehouse` | *translate error* | – | – | – | – | – | – | – | – | – | – |
| `q2` | `prograph_warehouse` | 11,917 | 99,208 | 7 | 18 | `2 / 4 / 0 / 4` | `12 / 0` | 129.3M | 528.5 MB | 2,080.7 MB | 0 MB | no |
| `q3` | `ontop_warehouse` | 23,314 | 762 | 7 | 12 | `0 / 6 / 0 / 0` | **`13` / 0** | 67.0M | 172.2 MB | 1,026.1 MB | **11,724.8 MB** | no |
| `q3` | **`gsql2rsql_warehouse`** | **8,347** | 4,824 | 7 | 12 | `0 / 6 / 0 / 0` | `0 / 0` | 67.0M | 172.2 MB | 4,648.9 MB | **0 MB** | no |
| `q3` | `prograph_warehouse` | 15,088 | 1,280 | 7 | 13 | `0 / 6 / 0 / 0` | `0 / 0` | 67.0M | 172.2 MB | 4,659.1 MB | **0 MB** | no |
| `q4` | `ontop_warehouse` | 7,771 | 28,483 | 100 | 113 | `4 / 4 / 0 / 2` | `201 / 10` | 418.4M | 1,141.1 MB | 4,600.9 MB | 0 MB | no |
| `q4` | **`gsql2rsql_warehouse`** | **6,750** | 5,944 | **2** | **6** | `0 / 0 / 2 / 0` | `0 / 2` | **6.1M** | **30.4 MB** | **10.0 MB** | 0 MB | **yes (`UnionLoop`)** |
| `q4` | `prograph_warehouse` | 263,816 | 84,810 | 392 | 583 | `80 / 186 / 0 / 3` | `4 / 11` | 120.6M | 665.6 MB | 34,273.7 MB | **78,494.2 MB** | no |
| `q5` | `ontop_warehouse` | *unsupported* | – | – | – | – | – | – | – | – | – | – |
| `q5` | `gsql2rsql_warehouse` | 4,244 *(wrong)* | 6,169 | 2 | 5 | `0 / 0 / 2 / 0` | `0 / 1` | 15.3M | 30.4 MB | 0.02 MB | 0 MB | yes (`UnionLoop`) |
| `q5` | **`prograph_warehouse`** | **74,085** | 15,463 | 2 | 5 | `1 / 0 / 1 / 1` | `3 / 2` | 45.2M | 91.3 MB | 2,797.3 MB | 0 MB | yes (`UnionLoop`) |
| `q6` | **`ontop_warehouse`** | **1,675** | 634 | 6 | 9 | `3 / 0 / 0 / 2` | `10 / 0` | **7.1M** | 92.8 MB | **0.00 MB** | 0 MB | no |
| `q6` | `gsql2rsql_warehouse` | 1,907 | 2,794 | 5 | 6 | `4 / 0 / 0 / 0` | `2 / 0` | 21.3M | 92.8 MB | 0.00 MB | 0 MB | no |
| `q6` | `prograph_warehouse` | 1,943 | 1,349 | 5 | 8 | `4 / 0 / 0 / 0` | `8 / 0` | 15.4M | 92.8 MB | 0.01 MB | 0 MB | no |
| `q7` | **`ontop_warehouse`** | **1,857** | 688 | 3 | 5 | `1 / 1 / 0 / 0` | `7 / 0` | **16.3M** | **56.0 MB** | **43.1 MB** | 0 MB | no |
| `q7` | `gsql2rsql_warehouse` | 2,562 | 5,528 | 3 | 5 | `0 / 2 / 0 / 0` | `3 / 0` | 16.3M | 137.5 MB | 47.2 MB | 0 MB | no |
| `q7` | `prograph_warehouse` | 2,317 | 2,351 | 5 | 7 | `0 / 3 / 0 / 0` | `6 / 1` | 28.1M | 86.5 MB | 84.6 MB | 0 MB | no |

**Per-query plan assessment:**
- **`q1_one_hop` (`ontop_warehouse` more efficient):** All three execute `3` table scans and `2` `ShuffledHashJoin`s, but Ontop projects only `id`/`label`/`src`/`dst` (`55.6 MB` read, `169.7 MB` shuffled), whereas `gsql2rsql` builds wide `NAMED_STRUCT` payloads (`212.0 MB` read, `521.5 MB` shuffled) and `prograph` adds `2` `NestedLoopJoin`s and reads `44.4M` rows (`1,309.8 MB` shuffled).
- **`q2_topk_then_match` (`ontop_warehouse` more efficient; not comparable to `gsql2rsql`):** `gsql2rsql` fails at translation (`translate_error`). Compared with `prograph`'s `99.2 KB` SQL (`7` scans, `18` shuffles, `4` `NestedLoopJoin`s, `129.3M` rows read, `2,080.7 MB` network), Ontop emits an `844`-char subquery (`5` scans, `9` shuffles, `0` NLJs, `70.7M` rows read, `329.7 MB` network — **6.3x less network traffic** and **3.9x faster**).
- **`q3_three_hop` (`gsql2rsql_warehouse` more efficient):** All three issue `7` scans and `6` `ShuffledHashJoin`s (`67.0M` rows, `172.2 MB` read), but Ontop emits `SELECT DISTINCT` over the 4-node join before `ORDER BY ... LIMIT 300`, forcing Photon into a `13`-node `PhotonGroupingAgg` across the full intermediate join that spills **11.7 GB** to disk (`23.3 s`). `gsql2rsql` (`8.3 s`) and `prograph` (`15.1 s`) stream straight into `PhotonTopK(300)` with `0` hash aggregates and `0` spill.
- **`q4_vlp_bounded` (`gsql2rsql_warehouse` more efficient):** `gsql2rsql` compiles bounded VLP to a `WITH RECURSIVE` (`UnionLoop`) CTE scanning the tables only **once** (`2` scans, `6` shuffles, `6.1M` rows read, `10.0 MB` shuffled, `6.75 s`). Ontop expands 1–4 hop branches into a `28.5 KB` `UNION ALL` tree (`100` scans, `113` shuffles, `418.4M` rows read, `4,600.9 MB` shuffled), yet stays entirely in Photon with `0` spill (`7.77 s`), outperforming `prograph`'s unpruned `84.8 KB` non-recursive union (`392` scans, `583` shuffles, **78.5 GB spill**, `263.8 s`).
- **`q5_vlp_unbounded` (cannot be compared directly):** Ontop rejects `ArbitraryLengthPath` (`unsupported`), `gsql2rsql`'s `UnionLoop` plan (`4.24 s`) returns a **wrong answer** (`42` of `385` rows), and only `prograph` (`74.09 s`, `UnionLoop` + `Window` deduplication, `45.2M` rows read, `2,797.3 MB` shuffled) returns the exact `385`-row multiset.
- **`q6_point_two_hop` (`ontop_warehouse` slightly more efficient; near tie):** All three push `'PRD-001'` down into `BroadcastHashJoin`s with `0.00–0.01 MB` network shuffle (`92.8 MB` read, `1.68–1.94 s`), with Ontop reading fewer rows (`7.1M` vs `21.3M` / `15.4M`) via early `LIMIT 1` semi-joins.
- **`q7_single_sourced_critical` (`ontop_warehouse` more efficient):** Ontop scans `3` tables (`16.3M` rows, `56.0 MB` read) with `1` `BroadcastHashJoin` + `1` `ShuffledHashJoin` (`1.86 s`), vs `2` `ShuffledHashJoin`s and wider column projection in `gsql2rsql` (`137.5 MB` read, `2.56 s`) and `5` scans / `28.1M` rows / `LeftOuter` join in `prograph` (`86.5 MB` read, `2.32 s`). (Note that warm Ontop `e2e_ms` is ~`2.80 s` due to JDBC result-set serialization overhead for 624 rows.)

## Expected Answers and Derivation

Existing Cypher `expected.json` files are **never modified**.
- Per-dataset `data/<dataset>/expected_sparql.json` files are generated by [`scripts/build_sparql_expected.py`](../scripts/build_sparql_expected.py) (or derived on the fly in `graphbench/run.py` when running against an unmodified volume).
- For `q1–q4` and `q6–q7`, `expected_sparql.json` reuses the exact entries and hashes from `expected.json`.
- For `q5_vlp_unbounded`, [`benchmarks/expected_sparql_q5.json`](../benchmarks/expected_sparql_q5.json) documents the size-invariant projection: taking the sorted set of unique `node_id` values from Cypher's 385 `(node_id, hops)` simple-edge paths yields 45 nodes (`PLT-02..PRD-042`, SHA-256 prefix `bb7ba9eaa1aede8503932508`), identical across all scales because `MADE_AT` stays within cluster 0.
