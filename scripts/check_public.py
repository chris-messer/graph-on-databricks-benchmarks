#!/usr/bin/env python
"""Scan the repo for things that must not be published: workspace hosts and URLs, warehouse/app/job IDs,
tokens, internal proxy hosts and emails other than the commit noreply address.

Scans every tracked or staged file (text and the text inside PNG metadata) and the messages of
commits not yet on origin/main. Exits 1 on any finding. Run before every push:

    python scripts/check_public.py
"""
from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ALLOWED_EMAILS = {"96750615+chris-messer@users.noreply.github.com"}

PATTERNS = {
    "databricks host": re.compile(r"[\w.-]+\.(cloud\.databricks\.com|azuredatabricks\.net|gcp\.databricks\.com)", re.I),
    "app url": re.compile(r"[\w.-]+\.databricksapps\.com", re.I),
    "warehouse http path": re.compile(r"/sql/1\.0/warehouses/\w+"),
    "workspace id url": re.compile(r"[?&]o=\d{6,}"),
    "adb host": re.compile(r"\badb-\d{6,}\b"),
    "token": re.compile(r"\b(dapi|dose|dkea)[0-9a-f]{20,}\b|\bgh[pousr]_[A-Za-z0-9]{30,}\b"),
    "bearer": re.compile(r"Bearer\s+[A-Za-z0-9._-]{20,}"),
    "16-hex id": re.compile(r"(?<![0-9A-Za-z.])(?=[0-9]*[a-f])[0-9a-f]{16}(?![0-9A-Za-z])"),
    "uuid": re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b"),
    "internal proxy": re.compile(r"pypi-proxy|proxy\.cloud\.databricks|go/pypi", re.I),
    "email": re.compile(r"[\w.+-]+@[\w-]+(\.[\w-]+)+"),
}
SKIP_SUFFIXES = {".pyc"}


def runtime_secrets() -> list[str]:
    """Values known only at run time (workspace host, warehouse IDs, app URL) that must not appear."""
    vals = []
    try:
        sys.path.insert(0, str(ROOT))
        from graphbench import warehouse

        w = warehouse.workspace_client()
        vals.append(w.config.host.replace("https://", "").rstrip("/"))
        vals += [x.id for x in w.warehouses.list()]
        try:
            app = w.apps.get(os.environ.get("GRAPHBENCH_APP_NAME", "graph-bench-runner"))
            vals += [v for v in (app.url, app.service_principal_client_id, str(app.service_principal_id or "")) if v]
            vals.append(app.url.replace("https://", "").rstrip("/"))
        except Exception:
            pass
    except Exception as e:
        print(f"note: could not load runtime values from the CLI profile ({type(e).__name__}); pattern scan only")
    return [v for v in vals if v and len(v) >= 6]


def files() -> list[Path]:
    out = subprocess.run(["git", "ls-files", "-co", "--exclude-standard"], cwd=ROOT, capture_output=True,
                         text=True, check=True).stdout.split()
    return [ROOT / f for f in out if (ROOT / f).is_file()]


def text_of(p: Path) -> str:
    data = p.read_bytes()
    if p.suffix == ".png":
        return "".join(chr(b) if 32 <= b < 127 else " " for b in data)
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        return ""


def unpushed_messages() -> str:
    r = subprocess.run(["git", "log", "--format=%an %ae %cn %ce %B", "origin/main..HEAD"], cwd=ROOT,
                       capture_output=True, text=True)
    if r.returncode != 0:
        r = subprocess.run(["git", "log", "--format=%an %ae %cn %ce %B", "-n", "50"], cwd=ROOT,
                           capture_output=True, text=True)
    return r.stdout


def scan(name: str, text: str, secrets: list[str], findings: list[str]) -> None:
    for label, pat in PATTERNS.items():
        for m in pat.finditer(text):
            hit = m.group(0)
            if label == "email" and hit in ALLOWED_EMAILS:
                continue
            findings.append(f"{name}: {label}: {hit[:6]}...")
    for s in secrets:
        if s in text:
            findings.append(f"{name}: runtime value (host/warehouse/app id) present")


def main():
    secrets = runtime_secrets()
    findings: list[str] = []
    for p in files():
        if p.suffix in SKIP_SUFFIXES or p.name == "check_public.py":
            continue
        scan(str(p.relative_to(ROOT)), text_of(p), secrets, findings)
    scan("unpushed commit messages", unpushed_messages(), secrets, findings)
    if findings:
        print("PUBLIC-REPO SCAN FAILED:")
        for f in findings:
            print("  " + f)
        sys.exit(1)
    print(f"public-repo scan clean ({len(files())} files, {len(secrets)} runtime values checked)")


if __name__ == "__main__":
    main()
