"""The analyse step: the task the designer works from, and the checks record-analysis applies.

The designer must answer everything discovery found, not only what it chooses to look at:
  - every producer of the table gets an action (convert, merge into one job, retire, ...)
  - every column mapping row gets a verdict (confirmed, corrected, unresolved)
  - every flag gets a decision
and the analysis is tied to the exact discovery.json it read (discovery_hash).
"""
from __future__ import annotations

from . import evidence as ev

GAP_CHECKLIST = [
    "columns with casespecific false used in joins, filters, GROUP BY or MERGE keys",
    "CHAR(n) columns compared or concatenated (trailing spaces)",
    "columns listed in pii",
    "every runtime_edges entry (jobs to retire or re-point at cutover)",
    "dynamic SQL, cursors, loops, error handlers, volatile tables, QUALIFY, MERGE",
    "date, timestamp, rounding, integer division and NULL handling",
    "every table_context entry (joins, filters, dedup) is carried into the job",
]


def mapping_keys(discovery: dict) -> list[tuple[str, str | None]]:
    return [(r["target_column"], r.get("producer")) for r in discovery["mapping"]["columns"]]


def producer_ids(discovery: dict) -> list[str]:
    return [discovery["producer"]["id"]] + [p["id"] for p in discovery.get("other_producers", [])]


def build_task(table: str, discovery: dict, discovery_path: str, write_to: str, notes: list[str]) -> dict:
    """Everything the designer needs, plus a template that already lists what must be answered."""
    refs = discovery.get("source_refs", {})
    template = {
        "object_id": table,
        "discovery_hash": discovery["input_hash"],
        "summary": "",
        "disposition": "",
        "approach": "",
        "confidence": 0,
        "producers": [{"producer": p, "action": "", "notes": "", "evidence": []} for p in producer_ids(discovery)],
        "mapping_review": [{"target_column": c, "producer": p, "verdict": "pending", "evidence": []}
                           for c, p in mapping_keys(discovery)],
        "flag_decisions": [{"flag": f, "decision": "", "evidence": []} for f in discovery.get("flags", [])],
        "reasons": [],
        "evidence": [],
        "gaps": [],
        "needs_human": True,
        "notes_applied": [],
        "authored_by": "agent",
    }
    return {
        "table": table,
        "discovery": discovery_path,
        "discovery_hash": discovery["input_hash"],
        "write_to": write_to,
        "notes": notes,
        "producers": [{"id": discovery["producer"]["id"], "type": discovery["producer"]["type"],
                       "repo": discovery["producer"]["repo"], "file": discovery["producer"]["file"],
                       "chain": discovery["producer"].get("chain", []), "schedule": discovery.get("schedule", {})}]
                     + [{"id": p["id"], "type": p.get("type"), "repo": p["repo"], "file": p["file"],
                         "chain": p.get("chain", []),
                         "schedule": p.get("schedule", {})}
                        for p in discovery.get("other_producers", [])],
        "cite_with": {repo: ref.split("@", 1)[-1] for repo, ref in refs.items()},
        "flags": discovery.get("flags", []),
        "mapping_rows": len(discovery["mapping"]["columns"]),
        "unresolved_columns": [r["target_column"] for r in discovery["mapping"]["columns"]
                               if r["kind"] in ("unresolved", "unmapped")],
        "gap_checklist": GAP_CHECKLIST,
        "template": template,
    }


def all_citations(a: dict) -> list[str]:
    out = list(a.get("evidence", []))
    for section in ("producers", "mapping_review", "flag_decisions"):
        for item in a.get(section, []):
            out += item.get("evidence", [])
    return out


def check(a: dict, discovery: dict, table: str, repos: dict) -> list[str]:
    """Problems that stop record-analysis. An empty list means the analysis may be recorded."""
    p: list[str] = []
    if a.get("object_id") != table:
        p.append(f"object_id is {a.get('object_id')}, expected {table}")
    if a.get("discovery_hash") != discovery.get("input_hash"):
        p.append("discovery_hash does not match the current discovery.json: discovery changed after the task "
                 "was made; run `mig analyse` again")

    want = set(producer_ids(discovery))
    got = [x["producer"] for x in a.get("producers", [])]
    if missing := sorted(want - set(got)):
        p.append(f"producers without an action: {', '.join(missing)}")
    if extra := sorted(set(got) - want):
        p.append(f"producers not in discovery: {', '.join(extra)}")
    for x in a.get("producers", []):
        if x.get("action") in ("convert", "merge_into_job") and not x.get("job"):
            p.append(f"producer {x['producer']}: name the PySpark job ('job')")
        if not x.get("evidence"):
            p.append(f"producer {x['producer']}: no evidence")

    keys = mapping_keys(discovery)
    reviewed: dict[tuple, dict] = {}
    for r in a.get("mapping_review", []):
        k = (r["target_column"], r.get("producer"))
        if k in reviewed:
            p.append(f"mapping_review lists {k[0]} ({k[1]}) twice")
        reviewed[k] = r
    if missing := [f"{c} ({pr})" for c, pr in keys if (c, pr) not in reviewed]:
        p.append(f"mapping rows without a verdict: {', '.join(missing)}")
    if extra := [f"{c} ({pr})" for c, pr in reviewed if (c, pr) not in set(keys)]:
        p.append(f"mapping_review rows not in discovery: {', '.join(extra)}")
    for (c, pr), r in reviewed.items():
        if r["verdict"] == "pending":
            p.append(f"mapping {c} ({pr}) is still pending")
        if r["verdict"] == "corrected" and (not r.get("rule") or not r.get("evidence")):
            p.append(f"mapping {c} ({pr}) is corrected: give the correct 'rule' and evidence")
        if r["verdict"] == "unresolved" and not a.get("needs_human"):
            p.append(f"mapping {c} ({pr}) is unresolved, so needs_human must be true")

    flags = discovery.get("flags", [])
    decided = [f["flag"] for f in a.get("flag_decisions", [])]
    if missing := [f for f in flags if f not in decided]:
        p.append(f"flags without a decision: {', '.join(missing)}")
    if extra := [f for f in decided if f not in flags]:
        p.append(f"decisions for flags discovery does not have: {', '.join(extra)}")

    if (a.get("gaps") or a.get("confidence", 0) < 0.8) and not a.get("needs_human"):
        p.append("needs_human must be true when there are gaps or confidence is below 0.8")
    if a.get("approach") == "consolidated" and len(want) < 2 and a.get("disposition") == "REPLACE":
        p.append("approach 'consolidated' needs more than one producer")

    p += ev.check(all_citations(a), repos)
    return p
