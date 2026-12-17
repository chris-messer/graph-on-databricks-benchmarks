# Step 1: Open-Source SPARQL-over-SQL Feasibility on Databricks SQL

Before building a SPARQL benchmark adapter, we evaluated the three open-source virtual SPARQL-over-SQL (OBDA / R2RML) engines—**Ontop**, **Sparqlify**, and **D2RQ**—against Databricks SQL over JDBC (`databricks-jdbc` 2.7.3 and 1.0.7-oss) on the `s100k` Delta tables (`spark_nodes_s100k`: 100,506 rows; `spark_edges_s100k`: 415,481 rows) using a Small `Serverless Starter Warehouse`.

## Summary Verdict

| Engine | Version / Release | License | Maintenance Status | SparkSQL / Databricks SQL Support | `s100k` Serverless Probe Result | Verdict |
|---|---|---|---|---|---|---|
| **Ontop** | `5.5.0` | Apache-2.0 | Active (regular releases) | Native (`databricks-jdbc:2.7.3`, JDK 17+) | Setup 16.3 s (~201 MB RSS); passes `q1–q4, q6–q7` (`correct=True`); fails loudly on `q5` (`OntopUnsupportedInputQueryException`) | **Runnable** — selected for `ontop_warehouse` |
| **Sparqlify** | `0.9.8` (`sparqlify-core`) | Apache-2.0 | Unmaintained (CLI frozen at `0.8.4`, no SparkSQL backend) | None (`SqlBackendRegistry` lacks `SparkSQL`; forced `HIVE` backend) | Crashes on `conn.rollback()` under both JDBC drivers; behind a proxy shim, fails `q2`/`q4`/`q5`/`q7` and silently returns `0` rows without SQL on `q1`/`q3`/`q6` | **Evaluated, not runnable** |
| **D2RQ** | `v0.8.1` (`2012-06-22`) | Apache-2.0 | Archived (`2015-03-17` last commit) | None (`Vendor.SQL92` only) | No Maven artifacts; GitHub download URLs 404; Ant missing; `-source 1.5 -target 1.5` fails OpenJDK 17 `javac` | **Evaluated, not runnable** |

## Detailed Findings

### 1. Ontop `5.5.0` (Runnable)

- **Artifacts & Runtime:** `ontop-cli-5.5.0.zip` + `databricks-jdbc:2.7.3` on OpenJDK 17+ with `--add-opens=java.base/java.nio=ALL-UNNAMED` (required by Arrow memory buffers inside the Databricks JDBC driver).
- **JDBC & Attribution:** Passing `UserAgentEntry=graphbench-ontop` sets `client_application` cleanly in Databricks Query History, allowing exact `engine_ms` attribution via `graphbench.warehouse.server_times()`. Wrapping `java.sql.Driver` (`GraphBenchDriver`) issues `SET use_cached_result = false` and `SET STATEMENT_TIMEOUT = <timeout>` on every opened connection so warm runs never hit the warehouse result cache.
- **Mapping:** Native Ontop OBDA (`mappings/supply_chain.obda.tmpl`) maps all 6 node labels, 21 typed node columns, 7 direct predicates, and 7 reified edge classes cleanly over the wide typed Delta tables (`spark_nodes_<size>`, `spark_edges_<size>`).
- **Empirical Serverless Smoke Run (`s100k`, `Serverless Starter Warehouse` Small, `result_from_cache = false`, 1 cold + 3 warm runs per query):**
  - Startup (`ontop_init_ms`): `16.3 s` (`load_ms` `16.5 s`, `e2e` `19.3 s`; peak JVM RSS `206,260 kB` / ~201 MB measured in standalone probe).
  - `q1_one_hop`: `ok`, 300 rows, `correct=True` (cold `544.6 ms`, warm median `392.4 ms`, warm `engine_ms` `339.0 ms`, SQL `348` chars).
  - `q2_topk_then_match`: `ok`, 78 rows, `correct=True` (cold `874.1 ms`, warm median `653.3 ms`, warm `engine_ms` `597.0 ms`, SQL `849` chars).
  - `q3_three_hop`: `ok`, 300 rows, `correct=True` (cold `979.8 ms`, warm median `906.9 ms`, warm `engine_ms` `851.0 ms`, SQL `769` chars).
  - `q4_vlp_bounded`: `ok`, 1,161 rows, `correct=True` (cold `2,804.7 ms`, warm median `2,393.7 ms`, warm `engine_ms` `2,324.0 ms`, SQL `28,627` chars).
  - `q5_vlp_unbounded`: **loud failure (`unsupported`)** (`OntopUnsupportedInputQueryException: Unsupported arbitrary length path: ArbitraryLengthPath`) — Ontop 5.5.0 does not translate recursive `+` / `*` property paths to SQL CTEs.
  - `q6_point_two_hop`: `ok`, 19 rows, `correct=True` (cold `724.6 ms`, warm median `596.3 ms`, warm `engine_ms` `554.0 ms`, SQL `640` chars).
  - `q7_single_sourced_critical`: `ok`, 624 rows, `correct=True` (cold `491.4 ms`, warm median `367.6 ms`, warm `engine_ms` `322.0 ms`, SQL `691` chars).

### 2. Sparqlify `0.9.8` (Evaluated, Not Runnable)

- **Artifact resolution:** `org.aksw.sparqlify:sparqlify-core:0.9.8` resolves 302 Maven dependencies (`mvn dependency:copy-dependencies`), while the CLI distribution is frozen at `0.8.4`.
- **SQL backend failure:** `SqlBackendRegistry.apply("SparkSQL")` returns `null` (`Could not find backend: [SparkSQL]`).
- **JDBC transaction failure:** Programmatically forcing `SqlBackendRegistry.HIVE` crashes immediately on `conn.rollback()` under both JDBC drivers:
  - `databricks-jdbc:1.0.7-oss`: `DatabricksSQLFeatureNotImplementedException`
  - `databricks-jdbc:2.7.3`: `SQLException: [Databricks][JDBC](11680) Cannot use rollback while Connection is in auto-commit mode`
- **Behavior behind a JDBC proxy shim:** Wrapping `DataSource`/`Connection` to make `rollback()`, `commit()`, and `setAutoCommit(false)` no-ops allowed setup `LIMIT 1` type inspection queries to run (`STRING`, `BOOLEAN`, `INT`, `DOUBLE`), after which:
  - `q2_topk_then_match` & `q7_single_sourced_critical`: failed (`IllegalStateException: Could not decide on a best match from a set of candidates: []`).
  - `q4_vlp_bounded`: failed (`InvocationTargetException` in view candidate rewriting).
  - `q5_vlp_unbounded`: failed (`IllegalArgumentException: No enum constant org.aksw.jena_sparql_api.views.Ops.OpSequence`).
  - `q1_one_hop`, `q3_three_hop`, `q6_point_two_hop`: returned `0 rows` silently without sending any SQL query to Databricks (reproduced even on a minimal single-view supplier query, where Sparqlify's view-candidate matcher fails on the SQL string-typed `uri()` construction).

### 3. D2RQ `v0.8.1` (Evaluated, Not Runnable)

- **Abandonment:** Latest release (`v0.8.1`) is from `2012-06-22`; repository was archived after `2015-03-17`.
- **Unbuildable / unavailable:** No Maven Central coordinates exist for D2RQ 0.8.1, upstream release ZIP downloads return HTTP 404, `ant` is unavailable in the build environment, and `build.xml` targets `-source 1.5 -target 1.5`, which modern JDKs (`javac` 17+) reject outright (`rc=2`).
- **No Databricks / SparkSQL dialect:** Supports only legacy `Vendor.SQL92`, MySQL, PostgreSQL, Oracle, SQL Server, and HSQLDB.
