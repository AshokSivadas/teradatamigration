"""The review step: the task the reviewer works from, and the checks applied to review.json.

The reviewer is independent of the converter: it compares the PySpark jobs with the Teradata code and
the approved analysis, and gives a verdict on everything that was approved:
  - every job
  - every column mapping row (column and producer)
  - every table-level join, filter or dedup (table_context)
  - every gap and flag decision (G1.., F:<flag>)
The review is tied to the exact files record-conversion fingerprinted (conversion_fingerprint).
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

from . import evidence as ev
from .conversion import items_to_cover, jobs_from_analysis

ROW_VERDICTS = {"matches", "mismatch"}
ITEM_VERDICTS = {"handled", "not_handled"}


def conversion_fingerprint(out: Path) -> str:
    rec = json.loads((out / "conversion_record.json").read_text(encoding="utf-8"))
    return "sha256:" + hashlib.sha256(json.dumps(rec["files"], sort_keys=True).encode()).hexdigest()


def mapping_rows(discovery: dict, analysis: dict) -> list[tuple[str, str, str]]:
    """(column, producer, job) for every mapped column of a converted producer."""
    job_of = {p: j for j, ps in jobs_from_analysis(analysis).items() for p in ps}
    return [(r["target_column"], r["producer"], job_of[r["producer"]]) for r in discovery["mapping"]["columns"]
            if r.get("producer") in job_of and r["kind"] not in ("not_loaded", "unmapped")]


def build_task(table: str, discovery: dict, analysis: dict, out: Path, write_to: str) -> dict:
    jobs = jobs_from_analysis(analysis)
    refs = discovery.get("source_refs", {})
    template = {
        "table": table,
        "conversion_fingerprint": conversion_fingerprint(out),
        "summary": "",
        "jobs": [{"job": j, "file": f"job_{j}.py", "verdict": "pending", "note": ""} for j in jobs],
        "columns": [{"target_column": c, "producer": p, "job": j, "verdict": "pending",
                     "source": [], "job_lines": "", "note": ""} for c, p, j in mapping_rows(discovery, analysis)],
        "context": [{"text": t, "verdict": "pending", "job_lines": "", "note": ""}
                    for t in discovery["mapping"]["table_context"]],
        "items": [{"id": i["id"], "text": i["text"], "verdict": "pending", "test": "", "note": ""}
                  for i in items_to_cover(analysis)],
        "mismatches": [],
        "observations": [],
        "reviewer": "agent",
    }
    return {
        "table": table,
        "write_to": write_to,
        "do_not_read": [str(out / "conversion_notes.md"), str(out / "coverage.json")],
        "analysis": f"records/{table}/analysis.json",
        "discovery": f"records/{table}/discovery.json",
        "jobs": [{"job": j, "file": str(out / f"job_{j}.py"), "tests": str(out / f"test_{j}.py"),
                  "producers": [{"id": p} for p in ps]} for j, ps in jobs.items()],
        "producers": [{"id": discovery["producer"]["id"], "repo": discovery["producer"]["repo"],
                       "file": discovery["producer"]["file"]}]
                     + [{"id": p["id"], "repo": p["repo"], "file": p["file"]} for p in discovery.get("other_producers", [])],
        "cite_with": {repo: ref.split("@", 1)[-1] for repo, ref in refs.items()},
        "template": template,
    }


def _job_lines_ok(ref: str, out: Path, default_file: str | None) -> str | None:
    """'job_x.py:10-20' or '10-20' (in the row's job file). Returns a problem or None."""
    if not ref:
        return "no job_lines"
    file, _, rng = ref.rpartition(":") if ":" in ref else (default_file, "", ref)
    try:
        start, end = (int(x) for x in rng.split("-"))
    except ValueError:
        return f"job_lines '{ref}' is not <file>:<start>-<end>"
    path = out / (file or "")
    if not path.is_file():
        return f"job_lines '{ref}': file {file} not found"
    n = len(path.read_text(encoding="utf-8").splitlines())
    if not 1 <= start <= end <= n:
        return f"job_lines '{ref}' is outside {file} (1-{n})"
    return None


def check(r: dict, table: str, discovery: dict, analysis: dict, out: Path, repos: dict) -> list[str]:
    """Problems with review.json. Mismatches are reported separately by the caller (they block sign-off)."""
    p: list[str] = []
    if r.get("table") != table:
        p.append(f"table is {r.get('table')}, expected {table}")
    if r.get("conversion_fingerprint") != conversion_fingerprint(out):
        p.append("conversion_fingerprint does not match the recorded conversion: the review is of other code; "
                 "run `mig review` again")
    jobs = set(jobs_from_analysis(analysis))
    got_jobs = {j.get("job") for j in r.get("jobs", [])}
    if missing := sorted(jobs - got_jobs):
        p.append(f"jobs not reviewed: {', '.join(missing)}")
    for j in r.get("jobs", []):
        if j.get("verdict") not in ("ok", "mismatch"):
            p.append(f"job {j.get('job')}: verdict must be ok or mismatch, not {j.get('verdict')}")

    want = {(c, pr) for c, pr, _ in mapping_rows(discovery, analysis)}
    got = {(c.get("target_column"), c.get("producer")): c for c in r.get("columns", [])}
    if missing := sorted(f"{c} ({pr})" for c, pr in want - set(got)):
        p.append(f"columns not reviewed: {', '.join(missing)}")
    for (c, pr), row in got.items():
        if row.get("verdict") not in ROW_VERDICTS:
            p.append(f"column {c} ({pr}): verdict must be matches or mismatch, not {row.get('verdict')}")
            continue
        if problem := _job_lines_ok(row.get("job_lines", ""), out, f"job_{row.get('job')}.py"):
            p.append(f"column {c} ({pr}): {problem}")
        if not row.get("source"):
            p.append(f"column {c} ({pr}): cite the Teradata lines in 'source'")

    ctx_want = set(discovery["mapping"]["table_context"])
    ctx_got = {c.get("text"): c for c in r.get("context", [])}
    if missing := sorted(ctx_want - set(ctx_got)):
        p.append(f"table-level joins/filters not reviewed: {'; '.join(m[:60] for m in missing)}")
    for t, c in ctx_got.items():
        if c.get("verdict") not in ROW_VERDICTS:
            p.append(f"context '{t[:50]}': verdict must be matches or mismatch")
        elif c["verdict"] == "matches" and (problem := _job_lines_ok(c.get("job_lines", ""), out, None)):
            p.append(f"context '{t[:50]}': {problem}")

    item_ids = {i["id"] for i in items_to_cover(analysis)}
    got_items = {i.get("id"): i for i in r.get("items", [])}
    if missing := sorted(item_ids - set(got_items)):
        p.append(f"gaps/flags not reviewed: {', '.join(missing)}")
    for i, it in got_items.items():
        if it.get("verdict") not in ITEM_VERDICTS:
            p.append(f"{i}: verdict must be handled or not_handled, not {it.get('verdict')}")

    # every mismatch verdict must be listed as a mismatch, so nothing is signed off by accident
    flagged = ([f"column {c}" for (c, _), row in got.items() if row.get("verdict") == "mismatch"]
               + [f"context '{t[:40]}'" for t, c in ctx_got.items() if c.get("verdict") == "mismatch"]
               + [f"job {j['job']}" for j in r.get("jobs", []) if j.get("verdict") == "mismatch"]
               + [i for i, it in got_items.items() if it.get("verdict") == "not_handled"])
    if flagged and not r.get("mismatches"):
        p.append(f"verdicts say mismatch ({', '.join(flagged[:5])}) but 'mismatches' is empty")
    for m in r.get("mismatches", []):
        for k in ("where", "expected", "found", "severity"):
            if not m.get(k):
                p.append(f"mismatch '{m.get('where', '?')}': '{k}' is required")

    cites = [s for row in got.values() for s in row.get("source", [])]
    p += ev.check(cites, repos)
    return p
