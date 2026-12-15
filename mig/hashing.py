"""Fingerprints of records. Any change in content gives a different hash."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path


def hash_json(obj: object) -> str:
    """Stable hash of a JSON-like object (key order does not matter)."""
    canonical = json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return "sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def hash_file(path: str | Path) -> str:
    """Hash a JSON file by its content, not its formatting."""
    return hash_json(json.loads(Path(path).read_text(encoding="utf-8")))
