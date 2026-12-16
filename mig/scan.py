"""Single-folder scan, kept for scripts and tests. The estate scan (`python -m mig scan`) is the main entry.

Usage:
  python -m mig.scan --root sample/teradata --repo-name accelerator-sample --out records
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from .scanner.code import parse_script  # noqa: F401  (re-exported for callers)
from .scanner.ddl import apply_columns_csv, parse_ddl  # noqa: F401
from .scanner.estate import run
from .scanner.sql import analyse_statement, split_statements  # noqa: F401


def scan(root: Path, repo_name: str, columns_csv: Path | None = None,
         usage_csv: Path | None = None) -> list[dict]:
    """Scan one folder as one repository; return the records for every produced table."""
    cfg = {"repos": {repo_name: {"path": str(Path(root).resolve())}}}
    r = run(cfg, Path("."), Path("."), Path("."), columns_csv, usage_csv, write=False)
    return [r["records"][t] for t in sorted(r["records"])]


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--root", required=True)
    ap.add_argument("--repo-name", required=True)
    ap.add_argument("--out", default="records")
    ap.add_argument("--columns-csv", type=Path)
    ap.add_argument("--usage-csv", type=Path)
    a = ap.parse_args(argv)
    for rec in scan(Path(a.root), a.repo_name, a.columns_csv, a.usage_csv):
        table = rec["object_id"].removeprefix("table:")
        d = Path(a.out) / table
        d.mkdir(parents=True, exist_ok=True)
        (d / "scan.json").write_text(json.dumps(rec, indent=2) + "\n", encoding="utf-8")
        print(f"{table}: level {rec['level']}, {rec['producer']['type']}, reads {len(rec['reads'])} -> {d / 'scan.json'}")


if __name__ == "__main__":
    main()
