"""The validation file: how one table is compared with Teradata.

records/<TABLE>/validation.yaml says which columns are the key, which columns are left out of the
comparison (each with a reason), which numeric columns may differ by a tolerance, how the rows split
into segments, and an optional scope. `mig validation <TABLE>` drafts it from the discovery record;
an engineer completes it; the table's owner approves it (`mig approve-validation`, human-only),
because leaving a column out or allowing a tolerance weakens the comparison.

Facts are not in the file: which columns are NOT CASESPECIFIC, their types, and which are PII all
come from discovery.json, so they cannot be switched off here.
"""
from __future__ import annotations

import re
from pathlib import Path

import yaml

NUMERIC = ("INT", "INTEGER", "SMALLINT", "BYTEINT", "BIGINT", "DECIMAL", "NUMERIC", "NUMBER", "FLOAT",
           "REAL", "DOUBLE")
CLOCK = re.compile(r"\bCURRENT_(TIMESTAMP|DATE|TIME)\b|\bSYSDATE\b|\bNOW\(", re.I)
PREFIX = re.compile(r"^\s*'([^']+)'\s*\|\|")
MIN_REASON = 15


def is_numeric(ddl_type: str) -> bool:
    return ddl_type.split("(")[0].strip().upper() in NUMERIC


def _producer_name(pid: str) -> str:
    return pid.split(":")[-1].split(".")[-1].lower()


def draft(disc: dict) -> dict:
    """Propose a validation file from discovery. Deterministic: same record, same draft."""
    rows = (disc.get("mapping") or {}).get("columns") or []
    producers = {r["producer"] for r in rows}
    by_col: dict[str, list[dict]] = {}
    for r in rows:
        by_col.setdefault(r["target_column"], []).append(r)

    # A column that every producer fills with a fixed literal prefix ('FLT-' || ...) splits the rows
    # by producer: one segment per producer.
    segments = []
    for col, rs in by_col.items():
        prefixes = {r["producer"]: PREFIX.match(r.get("rule") or "") for r in rs}
        if len(producers) > 1 and set(prefixes) == producers and all(prefixes.values()):
            segments = [{"name": _producer_name(p), "column": col, "prefix": m.group(1)}
                        for p, m in sorted(prefixes.items())]
            break

    # A column that every producer sets from the clock cannot match between two runs.
    ignore = []
    for col, rs in by_col.items():
        if rs and all(r.get("kind") == "system" and CLOCK.search(r.get("rule") or "") for r in rs):
            ignore.append({"column": col,
                           "reason": f"set from the clock at load time ({rs[0]['rule']}); differs on every run"})

    return {"table": disc["object_id"].split(":", 1)[-1], "keys": [], "scope": None, "segments": segments,
            "ignore": ignore, "tolerances": {}}


def render(v: dict) -> str:
    """YAML with a comment per section, so the person completing it knows what each part does."""
    def dump(x):
        return yaml.safe_dump(x, sort_keys=False, default_flow_style=False).rstrip()

    out = [f"# How {v['table']} is compared with Teradata. Drafted by `mig validation`;",
           "# an engineer completes it, the owner approves it (python -m mig approve-validation).",
           f"table: {v['table']}", "",
           "# The columns that identify a row. Required. The DDL has no unique index, so a person names it.",
           dump({"keys": v["keys"]}), "",
           "# Optional: a predicate on the table, the same rows on both sides, e.g. TXN_DATE = DATE '{run_date}'.",
           dump({"scope": v["scope"]}), "",
           "# Rows split by key prefix; each segment is counted and compared on its own.",
           dump({"segments": v["segments"]}), "",
           "# Columns left out of the comparison. Each needs a reason; the owner approves them.",
           dump({"ignore": v["ignore"]}), "",
           "# Numeric columns allowed to differ by at most this amount.",
           dump({"tolerances": v["tolerances"]}), ""]
    return "\n".join(out)


def load(path: Path) -> dict:
    v = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(v, dict):
        raise ValueError(f"{path} is not a YAML mapping")
    return v


def check(v: dict, disc: dict, table: str) -> list[str]:
    """Every rule the validation file must meet before it can be approved or used."""
    p: list[str] = []
    cols = {c.upper(): m for c, m in (disc.get("columns") or {}).items()}
    known = {"table", "keys", "scope", "segments", "ignore", "tolerances"}
    for k in set(v) - known:
        p.append(f"unknown section '{k}' (allowed: {', '.join(sorted(known))})")
    if v.get("table") != table:
        p.append(f"table is {v.get('table')!r}, expected {table}")

    keys = v.get("keys") or []
    if not isinstance(keys, list) or not keys:
        p.append("keys: name the column(s) that identify a row")
        keys = []
    keys = [str(k).upper() for k in keys]
    for k in keys:
        if k not in cols:
            p.append(f"keys: {k} is not a column of {table}")
    if len(set(keys)) != len(keys):
        p.append("keys: a column is listed twice")

    ignored = []
    for i, e in enumerate(v.get("ignore") or []):
        if not isinstance(e, dict) or set(e) != {"column", "reason"}:
            p.append(f"ignore[{i}]: needs exactly 'column' and 'reason'")
            continue
        c = str(e["column"]).upper()
        ignored.append(c)
        if c not in cols:
            p.append(f"ignore[{i}]: {c} is not a column of {table}")
        if c in keys:
            p.append(f"ignore[{i}]: {c} is a key; a key cannot be left out")
        if len(str(e["reason"] or "").strip()) < MIN_REASON:
            p.append(f"ignore[{i}]: {c} needs a reason of at least {MIN_REASON} characters")

    tol = v.get("tolerances") or {}
    if not isinstance(tol, dict):
        p.append("tolerances: must be a mapping COLUMN: amount")
        tol = {}
    for c, amount in tol.items():
        cu = str(c).upper()
        if cu not in cols:
            p.append(f"tolerances: {cu} is not a column of {table}")
            continue
        if not is_numeric(cols[cu].get("type", "")):
            p.append(f"tolerances: {cu} is {cols[cu].get('type')}, not numeric")
        if cu in keys or cu in ignored:
            p.append(f"tolerances: {cu} is a key or ignored")
        if isinstance(amount, bool) or not isinstance(amount, (int, float)) or amount < 0:
            p.append(f"tolerances: {cu} needs a number of 0 or more")

    names = set()
    for i, s in enumerate(v.get("segments") or []):
        if not isinstance(s, dict) or set(s) != {"name", "column", "prefix"}:
            p.append(f"segments[{i}]: needs exactly 'name', 'column' and 'prefix'")
            continue
        if not re.fullmatch(r"[a-z0-9_]+", str(s["name"])):
            p.append(f"segments[{i}]: name must be lowercase letters, digits or _")
        if s["name"] in names:
            p.append(f"segments[{i}]: name {s['name']} is used twice")
        names.add(s["name"])
        if keys and str(s["column"]).upper() not in keys:
            p.append(f"segments[{i}]: column {s['column']} must be a key column")
        if not str(s["prefix"] or ""):
            p.append(f"segments[{i}]: prefix is empty")

    scope = v.get("scope")
    if scope is not None:
        p.extend(_check_scope(scope, cols))
    return p


def _check_scope(scope, cols: dict) -> list[str]:
    import sqlglot
    from sqlglot import exp

    if not isinstance(scope, str) or not scope.strip():
        return ["scope: must be a predicate, or null"]
    if re.search(r";|--|/\*", scope):
        return ["scope: no ';' or comments"]
    if re.sub(r"\{run_date\}", "", scope).count("{"):
        return ["scope: the only placeholder allowed is {run_date}"]
    try:
        tree = sqlglot.parse_one(scope.replace("{run_date}", "2000-01-01"), read="teradata")
    except Exception as e:  # noqa: BLE001 - sqlglot raises several kinds
        return [f"scope: not a valid predicate ({e.__class__.__name__})"]
    if not isinstance(tree, exp.Condition) or isinstance(tree, (exp.Column, exp.Literal)):
        return ["scope: must be a condition, e.g. TXN_DATE = DATE '{run_date}'"]
    if tree.find(exp.Select, exp.Subquery):
        return ["scope: no subqueries"]
    bad = sorted({c.name.upper() for c in tree.find_all(exp.Column)} - set(cols))
    return [f"scope: {c} is not a column of the table" for c in bad]


def scope_for(v: dict, run_date: str) -> str | None:
    s = v.get("scope")
    return s.replace("{run_date}", run_date) if s else None


def decision_id(table: str) -> str:
    """Validation approvals are kept in the decisions table under their own id."""
    return f"{table}#validation"


def status(s, records_dir: Path, table: str) -> tuple[str, list[str], str | None]:
    """('missing' | 'invalid' | 'unapproved' | 'approved', problems, hash of the current file)."""
    import json

    from .hashing import hash_json

    path = records_dir / table / "validation.yaml"
    if not path.exists():
        return "missing", [], None
    try:
        v = load(path)
    except (ValueError, yaml.YAMLError) as e:
        return "invalid", [str(e)], None
    disc = json.loads((records_dir / table / "discovery.json").read_text(encoding="utf-8"))
    problems = check(v, disc, table)
    if problems:
        return "invalid", problems, None
    h = hash_json(v)          # the content, not its comments or layout
    d = s.latest_decision(decision_id(table))
    if d is None or d["status"] != "approved" or d["analysis_hash"] != h:
        return "unapproved", [], h
    return "approved", [], h
