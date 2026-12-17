"""Checks that every evidence citation in an analysis points to lines that exist.

Citation format (file evidence):   <repo>@<commit>:<path>:<start>-<end>
Other evidence (not checked here):  telemetry:<...>, manual:<...>, or discovery:<field> (a field of discovery.json)

Repositories are mapped to local clones in config.yaml, e.g.
  repos:
    td-etl-scripts: ../td-etl-scripts
"""
from __future__ import annotations

import re
import subprocess
from pathlib import Path

CITATION = re.compile(r"^(?P<repo>[\w.-]+)@(?P<commit>[0-9a-fA-F]{6,40}):(?P<path>[^:]+):(?P<start>\d+)-(?P<end>\d+)$")


def parse(citation: str) -> dict | None:
    m = CITATION.match(citation)
    if not m:
        return None
    d = m.groupdict()
    d["start"], d["end"] = int(d["start"]), int(d["end"])
    return d


def _file_at_commit(repo_dir: Path, commit: str, path: str) -> str:
    out = subprocess.run(
        ["git", "-C", str(repo_dir), "show", f"{commit}:{path}"],
        capture_output=True, text=True,
    )
    if out.returncode != 0:
        raise FileNotFoundError(out.stderr.strip() or f"{path} not found at {commit}")
    return out.stdout


def check(evidence: list[str], repos: dict) -> list[str]:
    """Return a list of problems; an empty list means every citation checks out."""
    problems: list[str] = []
    for item in evidence:
        if item.startswith(("telemetry:", "manual:", "discovery:")):
            continue
        c = parse(item)
        if c is None:
            problems.append(f"unreadable citation: {item}")
            continue
        if c["start"] < 1 or c["end"] < c["start"]:
            problems.append(f"bad line range: {item}")
            continue
        repo_dir = repos.get(c["repo"])
        if isinstance(repo_dir, dict):
            repo_dir = repo_dir.get("path")
        if repo_dir is None:
            problems.append(f"repository not configured: {c['repo']}")
            continue
        try:
            text = _file_at_commit(Path(repo_dir), c["commit"], c["path"])
        except FileNotFoundError as e:
            problems.append(f"{item}: {e}")
            continue
        n = len(text.splitlines())
        if c["end"] > n:
            problems.append(f"{item}: file has only {n} lines")
    return problems
