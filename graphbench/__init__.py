"""Graph-on-Databricks benchmark harness: one spec, pluggable engine adapters, one results format."""
import os

os.environ.setdefault("RELATE_TELEMETRY", "off")

RESULTS_SCHEMA_VERSION = "1.1"
