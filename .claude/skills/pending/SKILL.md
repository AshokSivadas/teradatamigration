---
name: pending
description: Show what in the migration is waiting on a person - approvals for owners, re-approvals after a scan, and the next step of each table for engineers. Use for "/pending", "/pending <person>", or questions like "what needs my approval", "what is waiting", "what should I do next".
argument-hint: "[owner name | engineers | your name]"
---

# /pending

Read-only. You show and explain what is waiting; you never approve, reject or decide for anyone.

1. Run `python -m mig pending` (or `python -m mig pending --as <person>` if a person was named or the
   user says "mine" and you know their name or owner id from config.yaml).

2. Report it grouped by person, people's decisions first:
   - `APPROVE` / `RE-APPROVE`: the table, the owner, and the one-line reason (disposition, confidence,
     gaps, needs human review). Say plainly that only that owner can approve, in their own terminal,
     with the command shown.
   - `do`: the engineers' next step per table, with the command (`/analyse`, `/convert`, `/review`, ...).

3. If the user asks to act on an engineer task (for example "analyse it"), run that step's skill.
   If they ask you to approve or reject, do not: tell them the owner runs the command themselves.

4. If nothing is waiting, say so.
