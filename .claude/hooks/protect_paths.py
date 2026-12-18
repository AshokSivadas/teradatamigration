#!/usr/bin/env python3
"""PreToolUse hook for Edit|Write|MultiEdit|NotebookEdit.

Blocks (exit 2, reason on stderr so Claude sees it):
  - files owned by a mig command, for every session: overrides (mig correct), scan outputs (mig scan),
    registered records (mig register), Teradata exports (mig export), reconciliation results
    (mig reconcile), the state database,
    the copy of the source estate, and these hooks
  - writes by a subagent outside its own area (agent_type is sent for subagents)
"""
import fnmatch
import json
import os
import sys

OWNED = [  # (pattern, the command that writes it)
    ("overrides/*", "python -m mig correct (or /correct)"),
    ("estate/*", "python -m mig scan (or /scan)"),
    ("records/*/scan.json", "python -m mig scan"),
    ("records/*/mapping.csv", "python -m mig scan"),
    ("records/*/column_lineage.csv", "python -m mig scan"),
    ("records/*/discovery.json", "python -m mig register (or /register)"),
    ("records/*/history/*", "the mig commands"),
    ("records/*/task_*.json", "python -m mig analyse / convert"),
    ("output/pyspark/*/reconciliation.json", "python -m mig reconcile"),
    ("exports/*", "python -m mig export"),
    ("runs/*", "python -m mig load-inputs / mig run"),
    ("output/pyspark/*/conversion_record.json", "python -m mig record-conversion"),
    ("state.db", "the mig commands"),
    ("sample/teradata/*", "nobody: it is a copy of the source estate"),
    (".claude/hooks/*", "a person"),
    (".claude/settings.json", "a person"),
]
AGENT_ALLOWED = {
    "designer": ["records/*/analysis.json"],
    "converter": ["output/pyspark/*"],
    "reviewer": ["output/pyspark/*/review.json"],
}
AGENT_DENIED = {"converter": ["output/pyspark/*/review.json", "output/pyspark/*/.human_edited"]}

data = json.load(sys.stdin)
ti = data.get("tool_input", {})
path = ti.get("file_path") or ti.get("notebook_path") or ""
root = os.environ.get("CLAUDE_PROJECT_DIR", os.getcwd())
rel = os.path.relpath(os.path.abspath(path), root).replace(os.sep, "/") if path else ""

for pat, owner in OWNED:
    if fnmatch.fnmatch(rel, pat):
        print(f"Blocked: {rel} is written only by {owner}. Do not edit it directly.", file=sys.stderr)
        sys.exit(2)

agent = data.get("agent_type")
if agent in AGENT_ALLOWED:
    if not any(fnmatch.fnmatch(rel, p) for p in AGENT_ALLOWED[agent]) or \
            any(fnmatch.fnmatch(rel, p) for p in AGENT_DENIED.get(agent, [])):
        print(f"Blocked: the {agent} agent may only write {', '.join(AGENT_ALLOWED[agent])}; tried {rel}.",
              file=sys.stderr)
        sys.exit(2)
sys.exit(0)
