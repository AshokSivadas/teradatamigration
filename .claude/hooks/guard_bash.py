#!/usr/bin/env python3
"""PreToolUse hook for Bash.

Blocks (exit 2):
  - human-only decisions: mig approve, approve-validation, reject, record-review, and mig override --apply
    (a preview is allowed)
  - shell writes to files owned by a mig command (sed -i, >, tee, rm, mv, cp onto them)
  - changes to the state database outside mig (sqlite3 with INSERT, UPDATE, DELETE, DROP)
  - force pushes
`mig correct ... --apply` is allowed: it is how a correction the person asked for gets written.
"""
import json
import re
import sys

cmd = json.load(sys.stdin).get("tool_input", {}).get("command", "")

PROTECTED = r"(overrides/|estate/|records/[^/\s]+/(scan\.json|discovery\.json|mapping\.csv|column_lineage\.csv|history/)|state\.db|sample/teradata/|exports/|runs/|reconciliation\.json|conversion_record\.json)"
RULES = [
    (r"\bmig\s+(approve|approve-validation|reject|record-review)\b",
     "Approvals, rejections and review sign-off are human-only. Ask the person to run it in their own terminal."),
    (r"\bmig\s+override\b.*--apply\b",
     "Recording an analysis override is human-only. Show the preview and ask the person to run it with --apply."),
    (r"(sed\s+-i|>\s*|tee\s+|rm\s+(-\w+\s+)*|mv\s+|cp\s+[^|;&]*\s|truncate\s+)[^|;&]*" + PROTECTED,
     "That file is written only by a mig command (correct, scan, register, export, reconcile). Use the command."),
    (r"sqlite3\b.*\bstate\.db\b.*\b(insert|update|delete|drop|alter)\b",
     "The state database is changed only through mig commands."),
    (r"git\s+push\b.*(--force|\s-f\b)", "Force pushes are not allowed."),
]
for pat, msg in RULES:
    if re.search(pat, cmd, re.I | re.S):
        print(f"Blocked: {msg}", file=sys.stderr)
        sys.exit(2)
sys.exit(0)
