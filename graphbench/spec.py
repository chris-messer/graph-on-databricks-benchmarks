"""Load the versioned benchmark spec (benchmarks/spec.yaml)."""
from __future__ import annotations

import functools
from pathlib import Path

import yaml

SPEC_PATH = Path(__file__).resolve().parent.parent / "benchmarks" / "spec.yaml"


@functools.lru_cache(maxsize=1)
def load() -> dict:
    spec = yaml.safe_load(SPEC_PATH.read_text())
    spec["queries_by_id"] = {q["id"]: q for q in spec["queries"]}
    return spec


def query(query_id: str) -> dict:
    return load()["queries_by_id"][query_id]


def dataset(name: str) -> dict:
    return load()["datasets"][name]


def query_ids() -> list[str]:
    return [q["id"] for q in load()["queries"]]
