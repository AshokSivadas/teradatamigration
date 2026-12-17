"""mig override: a person changes the analysis. Preview by default; --apply records it (human-only).

  mig override <TABLE> disposition=RETIRE approach=not_applicable confidence=0.9 needs_human=false
  mig override <TABLE> summary="..."
  mig override <TABLE> producer <ID or short name> action=merge_into_job job=points_ledger notes="..."
  mig override <TABLE> column <COL> [producer=<ID or short name>] verdict=corrected rule="..." evidence=<citation>
  mig override <TABLE> flag <FLAG> decision="..." [evidence=<citation>]
  mig override <TABLE> add_gap "..." | remove_gap <N> | add_reason "..." | add_evidence <citation>

Several changes can go in one command. The changed analysis must pass every check record-analysis
applies (schema, coverage, citations, needs_human rules, not stale). It is then locked as human-made,
and the owner must approve this exact version.
"""
from __future__ import annotations

import copy

TOP = {"disposition", "approach", "confidence", "needs_human", "summary"}
SECTION = {"producer", "column", "flag"}
LIST_OPS = {"add_gap", "remove_gap", "add_reason", "add_evidence"}


class OverrideError(ValueError):
    pass


def _kv(tok: str) -> tuple[str, str] | None:
    if "=" not in tok:
        return None
    k, v = tok.split("=", 1)
    return k.strip(), v


def _value(k: str, v: str):
    if k == "confidence":
        try:
            return float(v)
        except ValueError as e:
            raise OverrideError(f"confidence must be a number, got {v}") from e
    if k == "needs_human":
        if v.lower() not in ("true", "false"):
            raise OverrideError("needs_human must be true or false")
        return v.lower() == "true"
    return v


def _find_producer(a: dict, ref: str) -> dict:
    hits = [p for p in a["producers"] if p["producer"] == ref or p["producer"].split(":")[-1].endswith(ref)]
    if len(hits) != 1:
        names = ", ".join(p["producer"] for p in a["producers"])
        raise OverrideError(f"producer '{ref}' matches {len(hits)} producers; use one of: {names}")
    return hits[0]


def apply(a: dict, tokens: list[str]) -> tuple[dict, list[str]]:
    """Return (changed analysis, change descriptions). Raises OverrideError on anything unclear."""
    new = copy.deepcopy(a)
    changes: list[str] = []
    i = 0

    def take_kvs(j: int) -> tuple[list[tuple[str, str]], int]:
        out = []
        while j < len(tokens) and tokens[j] not in SECTION and tokens[j] not in LIST_OPS and _kv(tokens[j]):
            k, v = _kv(tokens[j])
            if k in TOP:
                break
            out.append((k, v))
            j += 1
        return out, j

    while i < len(tokens):
        tok = tokens[i]
        kv = _kv(tok)
        if kv and kv[0] in TOP:
            k, v = kv
            old = new.get(k)
            new[k] = _value(k, v)
            changes.append(f"{k}: {old!r} -> {new[k]!r}")
            i += 1
        elif tok == "producer":
            if i + 1 >= len(tokens):
                raise OverrideError("producer needs an id or short name")
            p = _find_producer(new, tokens[i + 1])
            kvs, i = take_kvs(i + 2)
            if not kvs:
                raise OverrideError("producer needs at least one of action=, job=, notes=, evidence=")
            for k, v in kvs:
                if k == "evidence":
                    p["evidence"] = p.get("evidence", []) + [v]
                    changes.append(f"producer {p['producer']}: evidence + {v}")
                elif k in ("action", "job", "notes"):
                    changes.append(f"producer {p['producer']}: {k} {p.get(k)!r} -> {v!r}")
                    p[k] = v
                else:
                    raise OverrideError(f"producer: unknown field '{k}' (action, job, notes, evidence)")
        elif tok == "column":
            if i + 1 >= len(tokens):
                raise OverrideError("column needs a column name")
            col = tokens[i + 1].upper()
            kvs, i = take_kvs(i + 2)
            prod = dict(kvs).get("producer")
            rows = [r for r in new["mapping_review"] if r["target_column"] == col]
            if prod:
                pid = _find_producer(new, prod)["producer"]
                rows = [r for r in rows if r["producer"] == pid]
            if len(rows) != 1:
                raise OverrideError(f"column {col} matches {len(rows)} mapping rows"
                                    + ("; add producer=<id> (the table has several producers)" if len(rows) > 1 else ""))
            r = rows[0]
            for k, v in kvs:
                if k == "producer":
                    continue
                if k == "evidence":
                    r["evidence"] = r.get("evidence", []) + [v]
                    changes.append(f"column {col} ({r['producer']}): evidence + {v}")
                elif k in ("verdict", "rule", "note"):
                    changes.append(f"column {col} ({r['producer']}): {k} {r.get(k)!r} -> {v!r}")
                    r[k] = v
                else:
                    raise OverrideError(f"column: unknown field '{k}' (verdict, rule, note, evidence, producer)")
        elif tok == "flag":
            if i + 1 >= len(tokens):
                raise OverrideError("flag needs a flag name")
            name = tokens[i + 1]
            hits = [f for f in new["flag_decisions"] if f["flag"] == name]
            if not hits:
                raise OverrideError(f"flag '{name}' is not in this analysis: "
                                    + ", ".join(f["flag"] for f in new["flag_decisions"]) or "none")
            kvs, i = take_kvs(i + 2)
            for k, v in kvs:
                if k == "decision":
                    changes.append(f"flag {name}: decision changed")
                    hits[0]["decision"] = v
                elif k == "evidence":
                    hits[0]["evidence"] = hits[0].get("evidence", []) + [v]
                    changes.append(f"flag {name}: evidence + {v}")
                else:
                    raise OverrideError(f"flag: unknown field '{k}' (decision, evidence)")
        elif tok in LIST_OPS:
            if i + 1 >= len(tokens):
                raise OverrideError(f"{tok} needs a value")
            v = tokens[i + 1]
            if tok == "add_gap":
                new["gaps"].append(v)
                changes.append(f"gap added: {v}")
            elif tok == "remove_gap":
                try:
                    n = int(v)
                    removed = new["gaps"].pop(n - 1)
                except (ValueError, IndexError) as e:
                    raise OverrideError(f"remove_gap needs a gap number 1-{len(new['gaps'])}") from e
                changes.append(f"gap {n} removed: {removed}")
            elif tok == "add_reason":
                new["reasons"].append(v)
                changes.append(f"reason added: {v}")
            else:
                new["evidence"].append(v)
                changes.append(f"evidence added: {v}")
            i += 2
        else:
            raise OverrideError(f"cannot read '{tok}'. Allowed: {', '.join(sorted(TOP))}=..., "
                                "producer/column/flag <name> key=value..., add_gap, remove_gap, add_reason, add_evidence")
    if not changes:
        raise OverrideError("no change given")
    new["authored_by"] = "human"
    return new, changes
