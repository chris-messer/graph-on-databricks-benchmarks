"""Engine registry. To add an engine: write adapters/<engine>.py with an Adapter subclass, add one line here."""
from __future__ import annotations

import importlib

REGISTRY = {
    "networkx_local": "graphbench.adapters.networkx_engine:NetworkXLocal",
    "networkx_databricks_app": "graphbench.adapters.networkx_engine:NetworkXDatabricksApp",
    "relate_local": "graphbench.adapters.relate_engine:RelateLocal",
    "relate_databricks_app": "graphbench.adapters.relate_engine:RelateDatabricksApp",
    "gsql2rsql_warehouse": "graphbench.adapters.gsql2rsql_warehouse:Gsql2rsqlWarehouse",
    "prograph_warehouse": "graphbench.adapters.prograph_warehouse:PrographWarehouse",
    "ontop_warehouse": "graphbench.adapters.ontop_warehouse:OntopWarehouse",
}


def get(name: str):
    """Instantiate an adapter by registry name (imports lazily, so missing optional packages only
    break the engines that need them)."""
    module, cls = REGISTRY[name].split(":")
    return getattr(importlib.import_module(module), cls)()
