---
name: analyse
description: Analyse one registered Teradata table - prepare the task, have the designer agent write analysis.json (disposition, approach per producer, verdict on every column mapping, decision on every flag), and record it through the coordinator's gate. Use for "/analyse <SCHEMA.TABLE>" or when asked to analyse a table.
argument-hint: "<SCHEMA.TABLE> [note for the designer]"
---

# /analyse

Three steps: the coordinator prepares the task, the designer agent writes the analysis, the coordinator
checks and records it. You run the commands and the agent; you do not write the analysis yourself and
you never approve it.

## Steps

1. If no table was given, ask which one.

2. Prepare the task (the gate: the table must be registered):
   `python -m mig analyse <TABLE>` - add `--note "<text>"` for each note the person gave.
   If it prints `REFUSED`, show the message and stop (usually: run `/register` first).

3. Use the **designer** subagent. Prompt: "Analyse <TABLE>. Your task file is
   records/<TABLE>/task_analyse.json." Wait for it to finish.

4. Record it: `python -m mig record-analysis <TABLE>`.
   - If it prints `analysis rejected` with a list of problems, send the list back to the designer
     subagent ("Fix these problems in records/<TABLE>/analysis.json: ...") and run record-analysis again.
     Stop after two failed rounds and show the problems to the person.

5. Report briefly: disposition and approach; what happens to each producer; mapping verdicts
   (confirmed / corrected / unresolved, and every corrected or unresolved column by name); each flag
   decision in one line; the gaps; whether it needs human review; and who the owner is.

6. Next step for the person (not for you): the owner reviews `records/<TABLE>/analysis.json` and runs
   `python -m mig approve <TABLE> --as <owner>` or `reject` in their own terminal. It now appears in
   `/pending` for that owner.
