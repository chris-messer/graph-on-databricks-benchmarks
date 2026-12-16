"""Load the versioned analysis-track benchmark spec (benchmarks/analysis_spec.yaml)."""
from __future__ import annotations

import functools
from pathlib import Path

import yaml

ANALYSIS_SPEC_PATH = Path(__file__).resolve().parent.parent.parent / "benchmarks" / "analysis_spec.yaml"


@functools.lru_cache(maxsize=1)
def load() -> dict:
    s = yaml.safe_load(ANALYSIS_SPEC_PATH.read_text())
    s["algorithms_by_id"] = {a["id"]: a for a in s["algorithms"]}
    return s


def algorithm(algo_id: str) -> dict:
    return load()["algorithms_by_id"][algo_id]


def algorithm_ids() -> list[str]:
    return [a["id"] for a in load()["algorithms"]]


def dataset(name: str) -> dict:
    return load()["datasets"][name]


def timeout_for(algo_id: str, nodes: int | None = None, override_s: float | None = None) -> float:
    if override_s is not None:
        return float(override_s)
    s = load()
    a = s["algorithms_by_id"][algo_id]
    threshold = s.get("timeouts", {}).get("large_scale_node_threshold", 5_000_000)
    if nodes is not None and nodes >= threshold:
        return float(a.get("large_scale_timeout_s", a.get("timeout_s", 600)))
    return float(a.get("timeout_s", s.get("timeouts", {}).get("default_algorithm_timeout_s", 600)))


def networkx_not_run_reason(dataset_name: str, app_size: str | None = None) -> str | None:
    """Return 'not run: out of memory ...' if dataset_name exceeds NetworkX's RAM ceiling for app_size."""
    cfg = dataset(dataset_name)
    if cfg.get("networkx_not_run"):
        return cfg["networkx_not_run"]
    if app_size:
        by_size = cfg.get("networkx_not_run_by_size") or {}
        if app_size.upper() in by_size:
            return by_size[app_size.upper()]
        allowed = [x.upper() for x in cfg.get("networkx_app_sizes", [])]
        if allowed and app_size.upper() not in allowed:
            return f"not run: out of memory (exceeds {app_size.upper()} memory ceiling)"
    return None
