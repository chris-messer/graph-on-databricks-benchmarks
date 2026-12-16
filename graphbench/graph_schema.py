"""Labels, relationship types and the typed Delta column layout of the supply-chain graph.

Node and edge properties are stored as typed top-level columns, not a JSON blob:
gsql2rsql cannot read properties inside a JSON column, and prograph treats a property
it cannot map as null. Typed columns give both translators a fair test.
"""
from __future__ import annotations

NODE_LABELS = ["Supplier", "Part", "Product", "Customer", "DistributionCenter", "Plant"]

# (type, start label, end label)
EDGE_TYPES = {
    "SUPPLIES": ("Supplier", "Part"),
    "SUPPLIES_TO": ("Supplier", "Supplier"),
    "USED_IN": ("Part", "Product"),
    "MADE_AT": ("Product", "Plant"),
    "SHIPS_TO": ("Plant", "DistributionCenter"),
    "SERVES": ("DistributionCenter", "Customer"),
    "ORDERS": ("Customer", "Product"),
}

# One wide, sparse nodes table and one wide edges table. Columns a label/type does not use are NULL.
NODE_COLUMNS = [
    ("id", "string"), ("label", "string"), ("name", "string"),
    ("country", "string"), ("city", "string"), ("tier", "int"), ("risk_score", "double"),
    ("on_time_rate", "double"),
    ("category", "string"), ("unit_cost", "double"), ("lead_time_days", "int"), ("critical", "boolean"),
    ("sku", "string"), ("family", "string"), ("list_price", "double"), ("launch_year", "int"),
    ("capacity_units_per_week", "int"), ("utilization", "double"),
    ("region", "string"), ("sq_ft", "int"),
    ("segment", "string"), ("annual_revenue_usd", "bigint"),
]
EDGE_COLUMNS = [
    ("src", "string"), ("dst", "string"), ("type", "string"),
    ("unit_price", "double"), ("lead_time_days", "int"), ("share_pct", "double"),
    ("material", "string"),
    ("qty_per_unit", "int"),
    ("line", "string"), ("weekly_output", "int"),
    ("mode", "string"), ("transit_days", "int"),
    ("sla_days", "int"),
    ("units_ytd", "int"), ("orders_ytd", "int"), ("last_order_date", "string"),
]

LABEL_PROPS = {
    "Supplier": ["id", "name", "country", "city", "tier", "risk_score", "on_time_rate"],
    "Part": ["id", "name", "category", "unit_cost", "lead_time_days", "critical"],
    "Product": ["id", "name", "sku", "family", "list_price", "launch_year"],
    "Plant": ["id", "name", "city", "country", "capacity_units_per_week", "utilization"],
    "DistributionCenter": ["id", "name", "city", "region", "sq_ft"],
    "Customer": ["id", "name", "segment", "region", "annual_revenue_usd"],
}
TYPE_PROPS = {
    "SUPPLIES": ["unit_price", "lead_time_days", "share_pct"],
    "SUPPLIES_TO": ["material"],
    "USED_IN": ["qty_per_unit"],
    "MADE_AT": ["line", "weekly_output"],
    "SHIPS_TO": ["mode", "transit_days"],
    "SERVES": ["sla_days"],
    "ORDERS": ["units_ytd", "orders_ytd", "last_order_date"],
}

NODE_PROP_COLUMNS = [c for c, _ in NODE_COLUMNS if c not in ("label",)]
EDGE_PROP_COLUMNS = [c for c, _ in EDGE_COLUMNS if c not in ("src", "dst", "type")]


def table_names(catalog: str, schema: str, dataset: str, prefix: str | None = None) -> tuple[str, str]:
    """Delta tables of one dataset. GRAPHBENCH_TABLE_PREFIX ("" = the earlier laptop-built tables, "spark_" = the
    tables written by jobs/generate_delta.py) selects the build method."""
    import os

    p = os.environ.get("GRAPHBENCH_TABLE_PREFIX", "") if prefix is None else prefix
    return f"{catalog}.{schema}.{p}nodes_{dataset}", f"{catalog}.{schema}.{p}edges_{dataset}"
