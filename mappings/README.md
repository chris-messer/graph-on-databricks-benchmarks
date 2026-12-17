# RDF Mappings (`supply_chain`)

This directory contains the virtual knowledge graph (VKG) mapping templates for the typed Delta tables (`spark_nodes_<size>` / `nodes_<size>` and `spark_edges_<size>` / `edges_<size>` defined in [`graphbench/graph_schema.py`](../graphbench/graph_schema.py)).

## Files

- [`supply_chain.obda.tmpl`](supply_chain.obda.tmpl) — Native Ontop OBDA mapping used by `ontop_warehouse` (`Ontop 5.5.0`).
- [`supply_chain.r2rml.ttl.tmpl`](supply_chain.r2rml.ttl.tmpl) — Standard W3C R2RML mapping defining the exact same RDF graph over the same SQL projections.

At runtime, `{NODES_TABLE}` and `{EDGES_TABLE}` are instantiated with the catalog-qualified Delta table names for the requested dataset.

## Faithful RDF Modeling Choices

1. **Vocabulary & IRIs**
   - Namespace `sc:` is `http://graphbench.databricks.com/supply-chain#`.
   - Every node is identified by `sc:node/{id}` (`rdf:type sc:<Label>`), carrying `sc:id`, `sc:name`, and all typed properties of its label (6 labels, 21 property columns).

2. **Hybrid Dual Edge Representation (Direct + Reified)**
   - **Direct binary predicates** (`sc:node/{src} sc:<TYPE> sc:node/{dst}`) for all 7 edge types enable standard SPARQL 1.1 property paths (`(p1|^p1|...)`) and concise multi-hop graph joins.
   - **Reified edge resources** (`sc:edge/{TYPE}/{src}/{dst}` with `rdf:type sc:<TYPE>_Edge`, `sc:edgeSrc`, `sc:edgeDst`, and all typed edge properties across all 7 edge types) preserve edge properties cleanly without losing queryability on `q2_topk_then_match` (`sc:units_ytd`) or future edge-attribute queries.
   - Because `(src, type, dst)` is unique across all generated datasets (`0` duplicates verified at `poc` and `s100k`), `sc:edge/{TYPE}/{src}/{dst}` is an injective, deterministic IRI.

3. **Why Reification over RDF-star or Named Graphs**
   - **RDF-star (`<< s p o >>`)**: Not part of SPARQL 1.1 / W3C R2RML; Ontop 5.5.0 R2RML/OBDA and Sparqlify 0.9.8 do not expose RDF-star triple terms over relational mappings.
   - **Named Graphs**: Edge properties stored as triples in per-edge named graphs require `GRAPH ?g` wrappers across every query and offer no clean structural typing over edge attributes in standard OBDA/R2RML virtual mappings.
   - **Reified Edge Nodes + Direct Predicates**: Supported identically by SPARQL 1.1, OBDA, R2RML, `pyoxigraph`, `rdflib`, and Ontop 5.5.0, while keeping edge properties intact and property paths clean.
