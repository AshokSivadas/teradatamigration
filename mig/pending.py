"""mig pending: what is waiting on a person, and on whom.

Worked out from state.db (each table's stage and its latest decision), nothing else, so it is always
current. Owners see decisions (approve, reject, cutover); engineers see the next step of each table.
"""
from __future__ import annotations

import json
from pathlib import Path

from . import validation

ENGINEERS = "engineers"


def _last_reconcile(output_dir: Path, table: str) -> dict | None:
    f = output_dir / table / "reconciliation.json"
    if not f.exists():
        return None
    runs = json.loads(f.read_text(encoding="utf-8"))
    return runs[-1] if runs else None


def _record(records_dir: Path, table: str) -> dict | None:
    for name in ("discovery.json", "scan.json"):
        f = records_dir / table / name
        if f.exists():
            return json.loads(f.read_text(encoding="utf-8"))
    return None


def cutover_blockers(s, records_dir: Path, table: str) -> list[str]:
    """Facts from the scan records that a cutover of `table` alone would break. Information only:
    the cutover itself is a business decision taken outside this tool."""
    me = _record(records_dir, table)
    if not me:
        return []

    def producers(r):
        return {r["producer"]["id"]} | {o["id"] for o in r.get("other_producers", [])}

    mine, shared, readers = producers(me), [], []
    for d in sorted(p for p in records_dir.iterdir() if p.is_dir() and p.name != table):
        r = _record(records_dir, d.name)
        if not r:
            continue
        stage = s.stage(d.name) or "not registered"
        if producers(r) & mine and stage != "reconciled":
            shared.append(f"{d.name} ({stage})")
        if f"table:{table}" in r.get("reads", []) and stage != "reconciled":
            readers.append(f"{d.name} ({stage})")
    out = []
    if shared:
        out.append("shares its loading code with " + ", ".join(shared) + ": cut over together")
    if readers:
        out.append("read by " + ", ".join(readers) + " still loaded in Teradata: needs a copy back")
    return out


def compute(s, records_dir: Path, output_dir: Path, clean_runs_required: int = 10) -> list[dict]:
    items = []
    for row in s.all_status():
        t, stage, assignee = row["object_id"], row["stage"], row["assignee"]
        owner = s.owner_of(t) or "no owner mapped"
        history = list(s.history(t))
        last = history[-1] if history else None
        was_approved = any(d["status"] == "approved" for d in history)
        eng = assignee or ENGINEERS

        def add(who, kind, action, command, why="", label=""):
            human = kind in ("approval", "re-approval") or bool(label)
            items.append({"table": t, "stage": stage, "wave": row["wave"], "who": who, "kind": kind,
                          "action": action, "command": command, "why": why, "since": row["updated_at"],
                          "human": human, "label": label or {"approval": "APPROVAL",
                                                             "re-approval": "RE-APPROVAL"}.get(kind, "")})

        if stage == "discovered":
            if was_approved:
                add(eng, "re-approval", "analyse again: the record changed after it was approved",
                    f"/analyse {t}", "the owner must approve the new analysis")
            else:
                add(eng, "task", "analyse", f"/analyse {t}")
        elif stage == "analysed":
            if last and last["status"] == "rejected":
                add(eng, "task", "rework the analysis",
                    f'python -m mig analyse {t} --note "<what to change>", then /analyse {t}',
                    f"rejected by {last['actor']}: {last['reason'] or 'no reason given'}", label="REWORK")
            else:
                why = []
                a_file = records_dir / t / "analysis.json"
                if a_file.exists():
                    a = json.loads(a_file.read_text(encoding="utf-8"))
                    why.append(f"{a.get('disposition')}, confidence {a.get('confidence')}, {len(a.get('gaps', []))} gaps")
                    if a.get("needs_human"):
                        why.append("needs human review")
                if was_approved:
                    why.append("re-approval: an earlier version was approved")
                add(owner, "approval", "approve or reject the analysis",
                    f"python -m mig approve {t} --as {owner}   (or reject --reason \"...\")", "; ".join(why))
        elif stage == "approved":
            add(eng, "task", "convert", f"/convert {t}")
        elif stage == "converted":
            rv = output_dir / t / "review.json"
            if rv.exists() and json.loads(rv.read_text(encoding="utf-8")).get("mismatches"):
                add(eng, "task", "fix the conversion", f"/convert {t} with the mismatches as the note, then /review {t}",
                    "the review found mismatches", label="FIX")
            else:
                add(eng, "task", "review the conversion and sign it off",
                    f"/review {t}, then python -m mig record-review {t} --as <you>",
                    "the reviewer agent compares the job with the Teradata code; an engineer reads it and signs off",
                    label="REVIEW")
        elif stage in ("reviewed", "in_parallel_run"):
            vstate, vproblems, _ = validation.status(s, records_dir, t)
            run = _last_reconcile(output_dir, t)
            if vstate == "missing":
                add(eng, "task", "draft the validation file", f"python -m mig validation {t}",
                    "keys, ignored columns, tolerances and segments for the comparison with Teradata")
            elif vstate == "invalid":
                add(eng, "task", "complete the validation file",
                    f"edit records/{t}/validation.yaml, then python -m mig validation {t}",
                    "; ".join(vproblems[:3]) + (" ..." if len(vproblems) > 3 else ""), label="VALIDATION FILE")
            elif vstate == "unapproved":
                add(owner, "approval", "approve the validation file",
                    f"python -m mig approve-validation {t} --as {owner} --reason \"...\"",
                    "it decides the keys, the columns left out and the tolerances of the comparison",
                    label="VALIDATION APPROVAL")
            elif run and not run.get("clean"):
                add(eng, "task", "investigate reconciliation differences",
                    f"see output/pyspark/{t}/reconciliation.json; fix the job (/convert) or raise it with {owner}",
                    "; ".join(run.get("reasons", [])[:3]) or "the last run did not match Teradata",
                    label="INVESTIGATE")
            else:
                add(eng, "task", "run the next parallel-run reconciliation",
                    f"python -m mig run {t} --run-date <YYYY-MM-DD>, python -m mig export {t} --run-date "
                    f"<YYYY-MM-DD>, then python -m mig reconcile {t} --run-date <YYYY-MM-DD>",
                    f"{clean_runs_required} clean runs on different run dates are needed")
        elif stage == "reconciled":
            blockers = cutover_blockers(s, records_dir, t)
            run = _last_reconcile(output_dir, t)
            if run and run.get("baseline") == "file":
                blockers.insert(0, "the clean runs compare with a file baseline, not with Teradata itself")
            add(owner, "info", "decide the cutover with the business (outside this tool)",
                "parallel run continues: keep running python -m mig export / reconcile each run date",
                "; ".join(blockers) if blockers else f"{clean_runs_required} clean run dates; nothing else blocks it",
                label="CUTOVER DECISION")
    return items


def for_person(items: list[dict], person: str | None, owners: set[str]) -> list[dict]:
    """Owners see only what is waiting on them. 'engineers' sees the unassigned team tasks.
    Anyone else (an engineer) sees what is assigned to them plus the unassigned team tasks."""
    if not person:
        return items
    if person in owners:
        return [i for i in items if i["who"] == person]
    if person == ENGINEERS:
        return [i for i in items if i["who"] == ENGINEERS]
    return [i for i in items if i["who"] in (person, ENGINEERS)]


def footer(items: list[dict]) -> str:
    approvals = [i for i in items if i["kind"] in ("approval", "re-approval")]
    tasks = [i for i in items if i["kind"] == "task"]
    if not items:
        return "Waiting on people: nothing."
    by_owner: dict[str, int] = {}
    for i in approvals:
        by_owner[i["who"]] = by_owner.get(i["who"], 0) + 1
    parts = []
    if approvals:
        parts.append(f"{len(approvals)} approval(s) (" + ", ".join(f"{k} {v}" for k, v in sorted(by_owner.items())) + ")")
    if tasks:
        parts.append(f"{len(tasks)} engineer task(s)")
    return "Waiting on people: " + "; ".join(parts) + ". Details: python -m mig pending"


BAR = "=" * 78


def block(item: dict) -> str:
    """ACTION NEEDED when a person must decide or check; NEXT STEP when the next step needs nobody's judgement."""
    lines = [BAR]
    who = "the engineers" if item["who"] == ENGINEERS else item["who"]
    if item["human"]:
        lines.append(f"ACTION NEEDED - {item['label']}: {who} must {item['action']} ({item['table']}).")
    else:
        lines.append(f"NEXT STEP (no human decision needed): {item['action']} ({item['table']}).")
    if item["why"]:
        lines.append(f"  Why: {item['why']}")
    lines.append(f"  {'Then' if item['human'] else 'Run'}: {item['command']}")
    lines.append(BAR)
    return "\n".join(lines)
