"""Analysis-track benchmark package (whole-graph algorithms on the supply-chain datasets).

Kept in its own subpackage so it runs standalone (`python -m graphbench.analysis.run`) and plugs
cleanly into the Databricks App runner without touching query-track modules.
"""
from __future__ import annotations

import importlib

REGISTRY = {
    "networkx_analysis_local": "graphbench.analysis.networkx_adapter:NetworkXAnalysisLocal",
    "networkx_analysis_databricks_app": "graphbench.analysis.networkx_adapter:NetworkXAnalysisDatabricksApp",
    "graphframes_classic": "graphbench.analysis.graphframes_adapter:GraphFramesAnalysisClassic",
}


def get(name: str):
    """Instantiate an analysis adapter by registry name."""
    module, cls = REGISTRY[name].split(":")
    return getattr(importlib.import_module(module), cls)()
