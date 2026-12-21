# Architecture, reproduction and cleanup

- [How it ran](#how-it-ran)
- [Reproduce](#reproduce)
- [How to add an engine](#how-to-add-an-engine)
- [Results format](#results-format)
- [Repo layout](#repo-layout)
- [Cleanup](#cleanup)

## How it ran

Everything ran in Databricks. A laptop only deployed the bundle and read the results.

```mermaid
flowchart LR
  GEN["Generate job<br/>(serverless Spark)"] --> DELTA[("Delta tables<br/>nodes, edges per size")]
  DELTA --> BUILD["Build job<br/>Parquet, .rl file,<br/>reference answers"]
  BUILD --> VOL[("UC volume")]
  ORCH["Orchestration job"] -- "trigger file" --> VOL
  VOL --> APPS["3 runner apps<br/>MEDIUM, LARGE, XLARGE<br/>Relate, NetworkX"]
  DELTA --> WH["Warehouse job<br/>gsql2rsql, prograph, Ontop"]
  WH --> SQLW["SQL warehouse<br/>Small, Medium"]
  DELTA --> NW["nodeweave job<br/>(serverless Spark)"]
  DELTA --> GF["GraphFrames jobs<br/>(classic r6i.xlarge: 2w, 4w, 8w)"]
  APPS --> RES[("Delta results tables")]
  WH --> RES
  NW --> RES
  GF --> RES
  RES --> EXP["export scripts"] --> FILES["results/runs/*.jsonl"]
```

1. **Datasets in Delta.** A serverless job (`graph-bench-generate-delta`, [`jobs/generate_delta.py`](../jobs/generate_delta.py)) generates each size on Spark into typed Delta tables `spark_nodes_<size>` and `spark_edges_<size>`.
2. **Build to a volume.** A second serverless job (`graph-bench-build-rl`, [`jobs/build_rl.py`](../jobs/build_rl.py)) reads one size's Delta tables and writes Parquet, the Relate `.rl` store, the reference answers (`expected.json`) and a manifest to the volume. One size per run, on its own driver: builds never share a driver.
3. **One app per compute size.** Three copies of the runner app ([`app/main.py`](../app/main.py)) run at MEDIUM, LARGE and XLARGE. Each loads the dataset files from the volume and runs the ladder ([`graphbench/app_ladder.py`](../graphbench/app_ladder.py)): each (engine, size) pair in its own child process, smallest size first.
4. **Orchestration by a job.** `graph-bench-app-runs` ([`jobs/app_runs.py`](../jobs/app_runs.py)) has one serverless task per app: start and deploy the app, start the ladder, poll, stop the app.
5. **Trigger-file pattern.** A job task cannot call an app's API: the job's runtime credential gets 401. So the task writes a trigger file to the volume, the app polls for it and starts the ladder, and reports progress back through files in the volume.
6. **Results in Delta, written by the app.** The app writes every result row to `app_bench_results` (a MERGE per row through the app's SQL warehouse resource). The view `app_bench_results_final` adds the [reported status](details.md#reported-status).
7. **Warehouse engines from a job.** gsql2rsql and prograph run from a serverless job ([`jobs/warehouse_bench.py`](../jobs/warehouse_bench.py)) against a Small serverless warehouse for every size and a Medium one for 10M and 15M. Rows go to `warehouse_bench_results`.
8. **Analysis references.** [`jobs/analysis_reference.py`](../jobs/analysis_reference.py) writes NetworkX reference summaries (`analysis_expected.json`, 100k to 1M), and [`jobs/analysis_sparksql_reference.py`](../jobs/analysis_sparksql_reference.py) computes triangle count and components in plain Spark SQL (1.5M to 5M).
9. **nodeweave.** A separate serverless Spark job, not in this repo, ran nodeweave on the same datasets (same node and edge counts at every size) and wrote `analysis_results_nodeweave` in the same row format.
10. **GraphFrames on classic Spark.** [`jobs/graphframes_bench.py`](../jobs/graphframes_bench.py) runs open-source GraphFrames `0.12.3` (via [`graphbench/analysis/graphframes_adapter.py`](../graphbench/analysis/graphframes_adapter.py)) across 2-, 4-, and 8-worker memory-optimized (`r6i.xlarge`) classic job clusters under the `Job Compute` policy, writing rows to `analysis_results_graphframes` and a UC volume (`results_graphframes/`).
11. **Export.** [`scripts/export_final_results.py`](../scripts/export_final_results.py), [`scripts/export_sparql_results.py`](../scripts/export_sparql_results.py), and [`scripts/export_graphframes_results.py`](../scripts/export_graphframes_results.py) read the results tables or volume files, scrub workspace identifiers, validate each row against the schema and write `results/runs/*.jsonl`. Every table and chart is generated from those files.

## Reproduce

Prerequisites: Python 3.12 locally, the Databricks CLI with a configured profile, and a workspace with Unity Catalog, serverless jobs, serverless SQL and Databricks Apps.

```bash
python3.12 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
export DATABRICKS_CONFIG_PROFILE=<your-profile>   # host and warehouse come from the profile, never from the repo
```

**1. Deploy the bundle.** The `sandbox` target creates the schema, the volume, the jobs and the MEDIUM app; `sandbox-large` and `sandbox-xl` add the LARGE and XLARGE apps. Defaults: catalog `messer_sandbox_catalog`, schema `graph_bench`, volume `bench`; override with `--var`.

```bash
databricks bundle deploy -t sandbox -p <your-profile>
databricks bundle deploy -t sandbox-large -p <your-profile>
databricks bundle deploy -t sandbox-xl -p <your-profile>
.venv/bin/python scripts/grant_app.py   # USE SCHEMA + SELECT for each app's service principal
```

**2. Generate datasets and build the files**, one size per job run (never several builds on one driver):

```bash
databricks bundle run graph_bench_generate -t sandbox -p <your-profile> --params dataset=s1m
databricks bundle run graph_bench_build_rl -t sandbox -p <your-profile> --params dataset=s1m
```

**3. Run the in-app ladder** on all three apps (start, deploy, run, stop):

```bash
databricks bundle run graph_bench_app_runs -t sandbox -p <your-profile> --params run_tag=my_run
```

**4. Run the warehouse engines, analysis references, and GraphFrames classic jobs** with [`jobs/warehouse_bench.py`](../jobs/warehouse_bench.py), [`jobs/analysis_reference.py`](../jobs/analysis_reference.py), [`jobs/analysis_sparksql_reference.py`](../jobs/analysis_sparksql_reference.py) (serverless tasks), and [`jobs/graphframes_bench.py`](../jobs/graphframes_bench.py) (classic `r6i.xlarge` job clusters under `Job Compute` with `graphframes-py` and `graphframes-spark3_2.12` Maven coordinates; see each script's `--help`). The nodeweave runs cannot be reproduced from this repo: nodeweave is a proprietary Databricks library and its benchmark job is not published.

**5. Export, summarize, chart and scan:**

```bash
.venv/bin/python scripts/export_final_results.py        # Delta -> results/runs/*.jsonl (scrubbed, schema-checked)
.venv/bin/python scripts/export_graphframes_results.py  # Volume/Delta -> results/runs/classic-analysis-graphframes.jsonl
.venv/bin/python -m graphbench.summarize > results/SUMMARY.md
.venv/bin/python make_charts.py --engines-only
.venv/bin/python scripts/check_public.py               # run before every push
```

`scripts/generate_datasets.py`, `scripts/app_client.py` and `graphbench.run` still work for local development (the earlier, laptop-built method; see [`results/previous_method/`](../results/previous_method/README.md)).

## How to add an engine

1. **Write an adapter.** Create `graphbench/adapters/<engine>.py` with a subclass of `Adapter` from [`base.py`](../graphbench/adapters/base.py). Set `name`, `product`, `license` and `in_process`, and implement `version()`, `setup(dataset)` (returns setup metrics), `run(query)` (returns a `RunResult`; `query` is the spec entry, Cypher under `cypher`) and `teardown()`. Raise `Unsupported` or `TranslateError` for loud failures. Optional: `supported_queries`, `known_issues`, `deferred_engine_time = True` (fill `engine_ms` from warehouse query history), `compute()` (where it executes, no IDs).
2. **Register it** in `REGISTRY` in [`graphbench/adapters/__init__.py`](../graphbench/adapters/__init__.py). Imports are lazy, so a missing package only breaks that engine.
3. **Add dependencies** to `requirements.txt`.
4. **Run it locally** with `python -m graphbench.run --engines <name> --datasets poc`; results are checked against `expected.json` automatically. Then run it from a job or the app.
5. **Publish and chart.** Add a color and short name in `make_charts.py` (`BASE_COLORS`, `BASE_SHORT`) and an entry in `ENGINE_ORDER` in `graphbench/summarize.py`.

To add a query, append it to `benchmarks/spec.yaml` with a `key`, add a NetworkX function with the same id, and rebuild the reference answers. Bump `spec_version` if existing query semantics change.

### SPARQL 1.1 equivalent track

The retrieval spec (`benchmarks/spec.yaml`, `spec_version: "1.1"`) includes equivalent SPARQL 1.1 queries (`sparql`, `question`, `language_expressibility`), virtual OBDA/R2RML mappings ([`mappings/`](../mappings/README.md)), and the [`ontop_warehouse`](../graphbench/adapters/ontop_warehouse.py) adapter running Ontop 5.5.0 over JDBC against a SQL warehouse. Step 1 open-source feasibility (Ontop, Sparqlify, D2RQ) is documented in [docs/sparql-feasibility.md](sparql-feasibility.md); question equivalence, RDF modeling, and `expected_sparql.json` derivation are in [docs/sparql-track.md](sparql-track.md).

Run the SPARQL track on a serverless job via [`jobs/sparql_bench.py`](../jobs/sparql_bench.py), or rebuild/verify standalone SPARQL reference answers via [`scripts/build_sparql_expected.py`](../scripts/build_sparql_expected.py).

## Results format

`results/runs/` holds the final rows, one JSON object per line, following [`benchmarks/results.schema.json`](../benchmarks/results.schema.json) (JSON Schema 2020-12, `schema_version` 1.1).

| File | Contents |
|---|---|
| `app-query-{medium,large,xlarge}.jsonl` | Relate and NetworkX, retrieval track, one file per app size |
| `app-analysis-{medium,large,xlarge}.jsonl` | NetworkX, analysis track, one file per app size |
| `warehouse-scale.jsonl` | gsql2rsql and prograph, Small warehouse for 100k to 15M, Medium for 10M and 15M |
| `sparql-smoke.jsonl` | Ontop 5.5.0, SPARQL 1.1 equivalent track, Small warehouse smoke run at 100k |
| `sparql-scale.jsonl` | Ontop 5.5.0, SPARQL 1.1 equivalent track, Small warehouse scale run 100k to 15M |
| `serverless-analysis-nodeweave.jsonl` | nodeweave, analysis track, serverless Spark, 100k to 15M |
| `classic-analysis-graphframes.jsonl` | GraphFrames 0.12.3, analysis track, classic `r6i.xlarge` job clusters (`2w`, `4w`, `8w`), 100k to 15M |

| Field | Meaning |
|---|---|
| `run_id`, `timestamp` | One invocation of the runner; UTC time of the row |
| `track` / `query_language` | `query` (`cypher`), `analysis`, or `sparql` (`sparql`) |
| `engine`, `engine_version`, `spec_version`, `track` | Adapter name, package version, spec version, `query` (retrieval) or `analysis` |
| `dataset`, `scale` | Dataset name; `{clusters, nodes, edges}` |
| `phase` | `setup`, `query` (a query or an algorithm) or `reload` |
| `query_id`, `query_category`, `run_index`, `run_kind` | Query or algorithm id; 0 = `cold`, 1+ = `warm` |
| `status`, `error` | Raw status: `ok`, `unsupported`, `translate_error`, `error`, `timeout`, `oom`, `skipped` |
| `reported_status`, `reported_reason` | Status used in the tables, adding `harness_limited` and `not_run_oom` |
| `rows`, `result_hash`, `correct`, `correctness_flag`, `correctness_basis`, `correctness_detail`, `known_issue` | The answer and what it was checked against |
| `engine_ms`, `e2e_ms`, `translate_ms` | Timings |
| `peak_rss_mb`, `rss_mb` | Memory of the engine process (for nodeweave: the Spark driver's Python process) |
| `compute` | Where the engine executed: `databricks_app`, `sql_warehouse`, `serverless_spark_job`, or `classic_spark_job`, with generic size facts |
| `client` | Where `e2e_ms` was measured |
| `metrics` | Engine extras: SQL size, warehouse timings, load times, algorithm summaries |

Published files contain no workspace hosts, IDs, URLs or user names. [`graphbench/summarize.py`](../graphbench/summarize.py) is the reference reader: one record per (engine and where it ran, dataset, query) with cold time, warm median, reported status and correctness, plus the ceiling and agreement tables.

## Repo layout

```
benchmarks/spec.yaml               retrieval spec (Cypher + SPARQL 1.1 + result keys), datasets
benchmarks/expected_sparql_q5.json size-invariant SPARQL expected answer derivation for q5_vlp_unbounded
benchmarks/analysis_spec.yaml      analysis algorithms, parameters, time limits, correctness rules
benchmarks/results.schema.json     JSON Schema for result rows
mappings/                          OBDA (.obda.tmpl) and R2RML (.r2rml.ttl.tmpl) RDF mappings
graphbench/                        harness: adapters/, analysis/, run.py, app_ladder.py, app_results.py,
                                   reference.py, normalize.py, spark_gen.py, supply_chain.py, rl_build.py,
                                   warehouse.py, results.py, summarize.py
app/main.py                        benchmark runner app deployed as a Databricks App
jobs/                              serverless and classic job scripts (including sparql_bench.py, graphframes_bench.py)
databricks.yml, resources/         bundle (targets sandbox, sandbox-large, sandbox-xl)
scripts/                           export_final_results, export_sparql_results, export_graphframes_results,
                                   build_sparql_expected, check_public, grant_app, cleanup, and local tools
results/runs/                      final, scrubbed result rows
results/SUMMARY.md                 every table, generated by graphbench.summarize
results/previous_method/           archived rows from the first, laptop-built method
results/laptop_baseline/           results of the original laptop benchmark
docs/                              this page, docs/details.md, docs/sparql-track.md, docs/sparql-feasibility.md
images/                            charts
laptop_baseline/                   original laptop benchmark scripts and write-up
make_charts.py                     regenerates the charts
```

## Cleanup

These resources remain in the sandbox workspace. All three apps are stopped.

| Resource | Contents |
|---|---|
| Schema `messer_sandbox_catalog.graph_bench` | Delta tables `spark_nodes_<size>` and `spark_edges_<size>`, `app_bench_results` and the view `app_bench_results_final`, `warehouse_bench_results`, `analysis_results_nodeweave`, `analysis_sparksql_reference`, and older tables from the previous method |
| Volume `messer_sandbox_catalog.graph_bench.bench` | `datasets_spark/<size>/` (Parquet, `.rl`, reference answers, manifest), app run triggers and status, raw JSON Lines copies of the results |
| Apps `graph-bench-runner` (MEDIUM), `graph-bench-runner-large` (LARGE), `graph-bench-runner-xl` (XLARGE) | the runner, stopped |
| Jobs `graph-bench-generate-delta`, `graph-bench-build-rl`, `graph-bench-app-runs` | bundle-managed |
| Job `graph-bench-warehouse-scale` | created outside the bundle |
| SQL warehouse `graph-bench-medium` | Medium, serverless, auto-stop 10 minutes, used for 10M and 15M |
| Staged classic schema `chris_messer.graph_bench` (optional staged workspace) | `DEEP CLONE` copies of `spark_nodes_<size>`, `spark_edges_<size>`, `analysis_sparksql_reference`, `analysis_results_graphframes`, and volume `bench` (`datasets_spark/<size>/analysis_expected.json`, `results_graphframes/`). Job definitions and clusters were auto-terminating and cleaned up after export. |

To remove everything:

```bash
# apps, bundle jobs and bundle files (sandbox also owns the schema and volume)
databricks bundle destroy -t sandbox-xl -p <your-profile>
databricks bundle destroy -t sandbox-large -p <your-profile>
databricks bundle destroy -t sandbox -p <your-profile>
# if the schema is not removed because it still has tables (SQL editor or CLI):
#   DROP SCHEMA messer_sandbox_catalog.graph_bench CASCADE
# the job and warehouse created outside the bundle (look up their IDs by name first)
databricks jobs list -p <your-profile> --name graph-bench-warehouse-scale
databricks jobs delete <job-id> -p <your-profile>
databricks warehouses list -p <your-profile>
databricks warehouses delete <warehouse-id> -p <your-profile>
```

Everything in the schema and volume except the nodeweave rows is regenerated deterministically by the jobs in this repo; the generator is seeded.
