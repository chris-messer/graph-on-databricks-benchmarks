"""Describe where a benchmark ran (laptop, Databricks App container, SQL warehouse) and memory use."""
from __future__ import annotations

import functools
import os
import platform
import resource
import sys
from pathlib import Path


def is_databricks_app() -> bool:
    return bool(os.environ.get("DATABRICKS_APP_NAME"))


def is_databricks_job() -> bool:
    """A Databricks job task (serverless or cluster), as opposed to an app or a laptop."""
    return bool(os.environ.get("DATABRICKS_RUNTIME_VERSION")) and not is_databricks_app()


def peak_rss_mb() -> float:
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # macOS reports bytes, Linux kilobytes
    return round(rss / (1024 * 1024) if sys.platform == "darwin" else rss / 1024, 1)


def current_rss_mb() -> float | None:
    try:
        import psutil

        return round(psutil.Process().memory_info().rss / (1024 * 1024), 1)
    except Exception:
        return None


def cgroup_memory_limit_mb() -> float | None:
    for p in ("/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"):
        try:
            raw = Path(p).read_text().strip()
        except OSError:
            continue
        if raw.isdigit() and int(raw) < (1 << 60):
            return round(int(raw) / (1024 * 1024), 1)
    return None


def cpu_quota() -> float | None:
    try:
        quota, period = Path("/sys/fs/cgroup/cpu.max").read_text().split()
        if quota != "max":
            return round(int(quota) / int(period), 2)
    except (OSError, ValueError):
        pass
    return None


def total_memory_mb() -> float | None:
    try:
        import psutil

        return round(psutil.virtual_memory().total / (1024 * 1024), 1)
    except Exception:
        return None


@functools.lru_cache(maxsize=1)
def app_compute_size() -> tuple[str, str]:
    """(size, source): the size the Apps API reports for this app, else the bundle variable."""
    try:
        from databricks.sdk import WorkspaceClient

        size = WorkspaceClient().apps.get(os.environ["DATABRICKS_APP_NAME"]).compute_size
        if size is not None:
            return getattr(size, "value", str(size)), "apps_api"
    except Exception:
        pass
    return os.environ.get("GRAPHBENCH_APP_COMPUTE_SIZE", "unknown"), "bundle_variable"


def local_descriptor() -> dict:
    """The machine this Python process runs on, without hostnames or IDs."""
    if is_databricks_app():
        size, source = app_compute_size()
        return {
            "location": "databricks_app",
            "app_compute_size": size,
            "app_compute_size_source": source,
            "memory_limit_mb": cgroup_memory_limit_mb() or total_memory_mb(),
            "cpu_quota": cpu_quota(),
            "cpu_count": os.cpu_count(),
            "os": platform.system(),
            "arch": platform.machine(),
            "python": platform.python_version(),
        }
    return {
        "location": "databricks_job" if is_databricks_job() else "laptop",
        "memory_limit_mb": total_memory_mb(),
        "cpu_count": os.cpu_count(),
        "os": platform.system(),
        "arch": platform.machine(),
        "python": platform.python_version(),
    }
