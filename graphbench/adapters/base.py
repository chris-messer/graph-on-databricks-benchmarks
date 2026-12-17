"""The engine adapter interface. One subclass per engine; register it in adapters/__init__.py."""
from __future__ import annotations

import time
from dataclasses import dataclass, field


@dataclass
class RunResult:
    """What an adapter returns for one execution of one query."""
    rows: list[dict]                       # one dict per result row, keyed by RETURN column name
    e2e_ms: float                          # client-measured: translate + execute + fetch
    engine_ms: float | None = None         # time inside the engine (None: resolved later or unknown)
    translate_ms: float | None = None      # Cypher -> SQL, for translators
    extra: dict = field(default_factory=dict)


class Unsupported(Exception):
    """Raised by an adapter for a query it cannot run (recorded as status=unsupported)."""


class TranslateError(Exception):
    """Cypher could not be translated (recorded as status=translate_error)."""


class Adapter:
    #: registry key, also written to results rows as `engine`
    name: str = ""
    #: human-readable product name and version source
    product: str = ""
    license: str = ""
    #: benchmark track ("query" for Cypher, "sparql" for SPARQL) and query language
    track: str = "query"
    query_language: str = "cypher"
    #: optional query history client_application filter substring for deferred_engine_time
    client_application: str | None = None
    #: query ids this adapter can attempt; None = all queries in the spec
    supported_queries: set[str] | None = None
    #: query id -> known caveat, copied into the results row as `known_issue`
    known_issues: dict[str, str] = {}
    #: True if engine_ms comes from warehouse query history after the runs (see warehouse.server_times)
    deferred_engine_time: bool = False
    #: True if the engine holds the graph in this process (peak RSS is meaningful)
    in_process: bool = False

    def version(self) -> str:
        raise NotImplementedError

    def compute(self) -> dict:
        """Where the engine executes (see compute.py / warehouse.descriptor)."""
        raise NotImplementedError

    def supports(self, query: dict) -> tuple[bool, str | None]:
        if self.supported_queries is not None and query["id"] not in self.supported_queries:
            return False, f"{self.name} has no implementation of {query['id']}"
        return True, None

    def setup(self, dataset: str) -> dict:
        """Load or connect to the dataset. Returns setup metrics (e.g. load_ms, nodes, edges)."""
        raise NotImplementedError

    def run(self, query: dict) -> RunResult:
        raise NotImplementedError

    def teardown(self) -> None:
        pass

    #: True if reload() is implemented; the runner then records a phase=reload row after the queries
    supports_reload: bool = False

    def reload(self) -> dict:
        """Load the graph again in the same process from local files (no download) while the old copy is
        still open, then swap and release the old one, as an app does on reload. Briefly holds two copies.
        Returns metrics including load_ms."""
        raise NotImplementedError

    @staticmethod
    def now_ms(t0: float) -> float:
        return round((time.perf_counter() - t0) * 1000, 3)
