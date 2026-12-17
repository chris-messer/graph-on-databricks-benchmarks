"""Turn engine-specific result rows into comparable key tuples, and compare them with a reference answer.

Engines return nodes in different shapes: a relate.Node, a prograph dict with "properties", a
gsql2rsql struct (dict, Row or JSON text), or a plain id. All of them reduce to the node's `id`.
"""
from __future__ import annotations

import hashlib
import json
import re
from collections import Counter

_LEADING_ID = re.compile(r'^\s*\{\s*"id"\s*:\s*"([^"]+)"')
_NODE_IRI_RE = re.compile(r"^<?(?:https?://[^>#\s]+)?#node/([^>\s]+)>?$")


def entity_id(v):
    if v is None or isinstance(v, (int, float)):
        return v
    if isinstance(v, str):
        m_iri = _NODE_IRI_RE.match(v.strip())
        if m_iri:
            return m_iri.group(1)
        if v.lstrip().startswith("{"):
            # gsql2rsql structs can arrive as JSON text with unescaped nested JSON; read the leading id
            m = _LEADING_ID.match(v)
            if m:
                return m.group(1)
            try:
                return entity_id(json.loads(v))
            except ValueError:
                return v
        return v
    props = getattr(v, "properties", None)
    if isinstance(props, dict):
        return props.get("id")
    if hasattr(v, "asDict"):
        v = v.asDict()
    if isinstance(v, dict):
        if isinstance(v.get("properties"), dict):
            return v["properties"].get("id")
        if "id" in v:
            return v["id"]
    return str(v)


def _value(v, kind: str):
    if kind == "entity":
        return entity_id(v)
    if v is None:
        return None
    if kind == "int":
        return int(float(v))
    if kind == "float":
        return round(float(v), 6)
    return str(v)


def signatures(rows: list[dict], key: list[dict]) -> list[tuple]:
    return [tuple(_value(r.get(k["col"]), k["kind"]) for k in key) for r in rows]


def result_hash(sigs: list[tuple]) -> str:
    canon = json.dumps(sorted(sigs, key=lambda t: json.dumps(t)), separators=(",", ":"))
    return hashlib.sha256(canon.encode()).hexdigest()[:24]


def compare(sigs: list[tuple], expected: dict | None, max_samples: int = 5) -> tuple[bool | None, dict]:
    """Compare as multisets. Returns (correct, detail)."""
    if not expected or expected.get("hash") is None:
        return None, {"reason": "no reference answer for this dataset/query"}
    detail = {"reference_engine": expected.get("engine"), "expected_rows": expected.get("rows")}
    if result_hash(sigs) == expected["hash"]:
        return True, detail
    ref = expected.get("signatures")
    if ref is not None:
        got, want = Counter(map(tuple, sigs)), Counter(tuple(x) for x in ref)
        extra, missing = got - want, want - got
        detail.update({
            "only_in_engine": sum(extra.values()),
            "only_in_reference": sum(missing.values()),
            "sample_only_in_engine": [list(t) for t in list(extra)[:max_samples]],
            "sample_only_in_reference": [list(t) for t in list(missing)[:max_samples]],
        })
    return False, detail
