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

## Standalone Reference Verification

[`scripts/build_sparql_expected.py`](../scripts/build_sparql_expected.py) loads the Parquet node/edge datasets directly into an in-memory RDF 1.1 store (`pyoxigraph 0.5.14` and `rdflib 7.6.0` on `poc`) and validates every SPARQL query against the expected answers **before** any SQL translator is involved:

- **`poc` (814 nodes, 3,226 edges -> 26,310 RDF triples):**
  - `pyoxigraph 0.5.14`: `q1` (300 rows, `8.3 ms`), `q2` (70 rows, `5.9 ms`), `q3` (300 rows, `62.7 ms`), `q4` (312 rows, `90.2 ms`), `q5` (45 rows, `0.8 ms`), `q6` (19 rows, `0.4 ms`), `q7` (5 rows, `0.4 ms`) — **7/7 `correct=True`**.
  - `rdflib 7.6.0`: `q1` (`220.8 ms`), `q4` (`31,384 ms`), `q5` (`6.7 ms`), `q6` (`89.8 ms`), `q7` (`21.8 ms`) all **`correct=True`** (`q2`/`q3` skipped in rdflib due to unindexed pure-Python BGP join ordering).
- **`s100k` (100,506 nodes, 415,481 edges -> 3,364,428 RDF triples):**
  - `pyoxigraph 0.5.14`: `q1` (300 rows, `385.8 ms`), `q2` (78 rows, `805.7 ms`), `q3` (300 rows, `29,190.6 ms`), `q4` (1,161 rows, `296.5 ms`), `q5` (45 rows, `1.4 ms`), `q6` (19 rows, `0.3 ms`), `q7` (624 rows, `47.5 ms`) — **7/7 `correct=True`**.

## `ontop_warehouse` `s100k` Serverless Smoke Results

Exported to [`results/runs/sparql-smoke.jsonl`](../results/runs/sparql-smoke.jsonl) from [`jobs/sparql_bench.py`](../jobs/sparql_bench.py) (`Serverless Starter Warehouse` Small, `result_from_cache = false` via `GraphBenchDriver` shim, 1 cold + 3 warm runs per query; setup `ontop_init_ms = 16.3 s`, `load_ms = 16.5 s`):

| Query | Expressibility | Status | Rows | Correct (`expected_sparql`) | Cold `e2e_ms` | Warm median `e2e_ms` | Warm `engine_ms` |
|---|---|---|---:|---|---:|---:|---:|
| `q1_one_hop` | `exact` | `ok` | 300 | **True** | 544.6 | 392.4 | 339.0 |
| `q2_topk_then_match` | `exact` | `ok` | 78 | **True** | 874.1 | 653.3 | 597.0 |
| `q3_three_hop` | `exact` | `ok` | 300 | **True** | 979.8 | 906.9 | 851.0 |
| `q4_vlp_bounded` | `exact` | `ok` | 1,161 | **True** | 2,804.7 | 2,393.7 | 2,324.0 |
| `q5_vlp_unbounded` | `approximate` | `unsupported` | – | – | – | – | – |
| `q6_point_two_hop` | `exact` | `ok` | 19 | **True** | 724.6 | 596.3 | 554.0 |
| `q7_single_sourced_critical` | `exact` | `ok` | 624 | **True** | 491.4 | 367.6 | 322.0 |

## Expected Answers and Derivation

Existing Cypher `expected.json` files are **never modified**.
- Per-dataset `data/<dataset>/expected_sparql.json` files are generated by [`scripts/build_sparql_expected.py`](../scripts/build_sparql_expected.py) (or derived on the fly in `graphbench/run.py` when running against an unmodified volume).
- For `q1–q4` and `q6–q7`, `expected_sparql.json` reuses the exact entries and hashes from `expected.json`.
- For `q5_vlp_unbounded`, [`benchmarks/expected_sparql_q5.json`](../benchmarks/expected_sparql_q5.json) documents the size-invariant projection: taking the sorted set of unique `node_id` values from Cypher's 385 `(node_id, hops)` simple-edge paths yields 45 nodes (`PLT-02..PRD-042`, SHA-256 prefix `bb7ba9eaa1aede8503932508`), identical across all scales because `MADE_AT` stays within cluster 0.
