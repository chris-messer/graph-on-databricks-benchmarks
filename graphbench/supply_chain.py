"""Deterministic synthetic supply-chain graph (one cluster, the POC graph: 814 nodes, 3,226 edges).

Copied from the relate-graph-viewer-poc generator, unchanged, so cluster 0 of every
benchmark dataset is exactly the POC graph. datasets.py tiles it to larger scales.

Node rows:  {"id", "label", "props": {...}}
Edge rows:  {"src", "dst", "type", "props": {...}}
"""
from __future__ import annotations

import random
from datetime import date, timedelta

SEED = 20261203

COUNTRIES = {
    "USA": ["Detroit", "Austin", "Columbus", "Phoenix", "Charlotte"],
    "Mexico": ["Monterrey", "Querétaro", "Guadalajara"],
    "Germany": ["Stuttgart", "Munich", "Leipzig"],
    "China": ["Shenzhen", "Suzhou", "Ningbo"],
    "Japan": ["Nagoya", "Osaka"],
    "South Korea": ["Ulsan", "Busan"],
    "Vietnam": ["Hai Phong", "Ho Chi Minh City"],
    "India": ["Pune", "Chennai"],
    "Poland": ["Wrocław", "Gdańsk"],
    "Canada": ["Windsor", "Toronto"],
}
REGIONS = ["Northeast", "Southeast", "Midwest", "Southwest", "West", "Canada", "Mexico", "EMEA"]
DC_CITIES = [
    ("Newark", "Northeast"), ("Allentown", "Northeast"), ("Atlanta", "Southeast"), ("Jacksonville", "Southeast"),
    ("Chicago", "Midwest"), ("Indianapolis", "Midwest"), ("Kansas City", "Midwest"), ("Dallas", "Southwest"),
    ("Houston", "Southwest"), ("Phoenix", "Southwest"), ("Reno", "West"), ("Ontario CA", "West"),
    ("Seattle", "West"), ("Toronto", "Canada"), ("Montreal", "Canada"), ("Monterrey", "Mexico"),
    ("Mexico City", "Mexico"), ("Rotterdam", "EMEA"), ("Hamburg", "EMEA"), ("Lyon", "EMEA"),
]
PART_CATEGORIES = {
    "Electronics": ["MCU board", "Power module", "Sensor array", "Wiring harness", "Display panel", "Battery cell", "Inverter"],
    "Mechanical": ["Bearing", "Gear set", "Shaft", "Housing", "Bracket", "Spring pack", "Fastener kit"],
    "Hydraulics": ["Pump", "Valve block", "Hose assembly", "Cylinder", "Seal kit"],
    "Plastics": ["Molded cover", "Grip", "Bezel", "Duct", "Clip set"],
    "Metals": ["Steel frame", "Aluminum extrusion", "Cast bracket", "Sheet panel"],
}
SUPPLIER_WORDS = ["Apex", "Nordic", "Pacific", "Summit", "Keystone", "Vertex", "Harbor", "Ironwood", "Bluefin",
                  "Granite", "Meridian", "Silverline", "Redwood", "Orion", "Atlas", "Cobalt", "Falcon", "Lumen",
                  "Pioneer", "Quantum"]
SUPPLIER_SUFFIX = ["Components", "Industries", "Precision", "Manufacturing", "Technologies", "Metalworks", "Systems"]
PRODUCT_FAMILIES = {
    "Cordless Tools": ["Drill", "Impact Driver", "Circular Saw", "Angle Grinder", "Jigsaw", "Rotary Hammer"],
    "Outdoor Power": ["Mower", "Trimmer", "Leaf Blower", "Chainsaw", "Hedge Cutter"],
    "Compressors": ["Pancake Compressor", "Twin-Stack Compressor", "Inflator"],
    "Pressure Washers": ["Pressure Washer", "Surface Cleaner"],
    "Generators": ["Portable Generator", "Inverter Generator"],
}
CUSTOMER_WORDS = ["Home", "Pro", "Build", "Supply", "Hardware", "Depot", "Outfitters", "Contractors", "Rental",
                  "Fleet", "Garden", "Industrial", "Northside", "Coastal", "Prairie", "Metro", "Valley", "Lakeside"]
SEGMENTS = ["Big-box retail", "Independent dealer", "E-commerce", "Rental fleet", "Industrial distributor", "Contractor"]


def generate(seed: int = SEED) -> tuple[list[dict], list[dict]]:
    rnd = random.Random(seed)
    nodes: list[dict] = []
    edges: list[dict] = []

    def node(nid: str, label: str, **props):
        nodes.append({"id": nid, "label": label, "props": {"id": nid, **props}})

    def edge(src: str, dst: str, etype: str, **props):
        edges.append({"src": src, "dst": dst, "type": etype, "props": props})

    # Suppliers (tier 1 and tier 2)
    suppliers = []
    used_names = set()
    for i in range(60):
        while True:
            name = f"{rnd.choice(SUPPLIER_WORDS)} {rnd.choice(SUPPLIER_SUFFIX)}"
            if name not in used_names:
                used_names.add(name)
                break
        country = rnd.choices(list(COUNTRIES), weights=[6, 4, 3, 6, 2, 2, 3, 3, 2, 2])[0]
        sid = f"SUP-{i + 1:03d}"
        node(sid, "Supplier", name=name, country=country, city=rnd.choice(COUNTRIES[country]),
             tier=1 if i < 40 else 2, risk_score=round(rnd.betavariate(2, 5), 2),
             on_time_rate=round(rnd.uniform(0.78, 0.995), 3))
        suppliers.append(sid)
    tier1, tier2 = suppliers[:40], suppliers[40:]

    # Parts
    parts = []
    for i in range(320):
        cat = rnd.choice(list(PART_CATEGORIES))
        base = rnd.choice(PART_CATEGORIES[cat])
        pid = f"PRT-{i + 1:04d}"
        node(pid, "Part", name=f"{base} {chr(65 + i % 26)}{i // 26 + 1}", category=cat,
             unit_cost=round(rnd.lognormvariate(2.3, 0.9), 2), lead_time_days=rnd.randint(5, 90),
             critical=rnd.random() < 0.15)
        parts.append(pid)
        # 1-3 suppliers per part; ~12% single-sourced on purpose
        k = 1 if rnd.random() < 0.12 else rnd.randint(2, 3)
        for sid in rnd.sample(tier1, k):
            edge(sid, pid, "SUPPLIES", unit_price=round(rnd.uniform(0.8, 1.3) * 10, 2),
                 lead_time_days=rnd.randint(5, 90), share_pct=round(100 / k, 1))
    # tier-2 suppliers feed tier-1 suppliers
    for sid in tier2:
        for t1 in rnd.sample(tier1, rnd.randint(1, 3)):
            edge(sid, t1, "SUPPLIES_TO", material=rnd.choice(["resin", "steel coil", "copper", "silicon", "aluminum ingot"]))

    # Plants
    plant_sites = [("USA", "Columbus"), ("USA", "Charlotte"), ("USA", "Austin"), ("Mexico", "Monterrey"),
                   ("Mexico", "Querétaro"), ("Germany", "Leipzig"), ("Poland", "Wrocław"), ("China", "Suzhou"),
                   ("Vietnam", "Hai Phong"), ("India", "Pune"), ("Canada", "Windsor"), ("USA", "Phoenix")]
    plants = []
    for i, (country, city) in enumerate(plant_sites):
        plid = f"PLT-{i + 1:02d}"
        node(plid, "Plant", name=f"{city} Assembly", city=city, country=country,
             capacity_units_per_week=rnd.randrange(4000, 30000, 500), utilization=round(rnd.uniform(0.55, 0.97), 2))
        plants.append(plid)

    # Distribution centers
    dcs = []
    for i, (city, region) in enumerate(DC_CITIES):
        did = f"DC-{i + 1:02d}"
        node(did, "DistributionCenter", name=f"{city} DC", city=city, region=region,
             sq_ft=rnd.randrange(250_000, 1_200_000, 25_000))
        dcs.append(did)
    dc_by_region: dict[str, list[str]] = {}
    for did, (_, region) in zip(dcs, DC_CITIES):
        dc_by_region.setdefault(region, []).append(did)
    for plid in plants:
        for did in rnd.sample(dcs, rnd.randint(3, 6)):
            edge(plid, did, "SHIPS_TO", mode=rnd.choice(["truck", "rail", "ocean", "intermodal"]),
                 transit_days=rnd.randint(1, 28))

    # Products
    products = []
    i = 0
    for family, bases in PRODUCT_FAMILIES.items():
        for base in bases:
            for tier in ["Compact", "Pro", "Max"][: rnd.randint(2, 3)]:
                i += 1
                prid = f"PRD-{i:03d}"
                node(prid, "Product", name=f"{tier} {base}", sku=f"SKU-{10000 + i * 37}", family=family,
                     list_price=round(rnd.uniform(59, 1899), 2), launch_year=rnd.randint(2018, 2026))
                products.append(prid)
                for pid in rnd.sample(parts, rnd.randint(5, 12)):
                    edge(pid, prid, "USED_IN", qty_per_unit=rnd.randint(1, 8))
                for plid in rnd.sample(plants, rnd.choice([1, 1, 2])):
                    edge(prid, plid, "MADE_AT", line=f"L{rnd.randint(1, 6)}",
                         weekly_output=rnd.randrange(200, 3000, 50))

    # Customers
    used_names = set()
    start = date(2026, 1, 1)
    for i in range(360):
        while True:
            name = f"{rnd.choice(CUSTOMER_WORDS)} {rnd.choice(CUSTOMER_WORDS)} {rnd.choice(['Co', 'LLC', 'Inc', 'Group'])}"
            if name not in used_names:
                used_names.add(name)
                break
        region = rnd.choice(REGIONS)
        cid = f"CUS-{i + 1:04d}"
        node(cid, "Customer", name=name, segment=rnd.choice(SEGMENTS), region=region,
             annual_revenue_usd=int(rnd.lognormvariate(15, 1.1)))
        edge(rnd.choice(dc_by_region[region]), cid, "SERVES", sla_days=rnd.randint(1, 5))
        for prid in rnd.sample(products, rnd.randint(2, 7)):
            edge(cid, prid, "ORDERS", units_ytd=rnd.randint(10, 5000), orders_ytd=rnd.randint(1, 60),
                 last_order_date=str(start + timedelta(days=rnd.randint(0, 330))))

    return nodes, edges


if __name__ == "__main__":
    n, e = generate()
    from collections import Counter
    print(len(n), "nodes", Counter(x["label"] for x in n))
    print(len(e), "edges", Counter(x["type"] for x in e))
