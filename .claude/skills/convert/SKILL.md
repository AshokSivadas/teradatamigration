---
name: convert
description: Convert one approved Teradata table into PySpark - prepare the task from the approved analysis, have the converter agent write the jobs, tests and coverage, and record it through the coordinator's gate (which runs the tests). Use for "/convert <SCHEMA.TABLE>" or when asked to convert a table.
argument-hint: "<SCHEMA.TABLE> [note for the converter]"
---

# /convert

Three steps: the coordinator prepares the task (only for an approved analysis), the converter agent
writes the code, the coordinator checks it, runs the tests and records it. You run the commands and
the agent; you never write the jobs yourself and you never sign off the review.

## Steps

1. If no table was given, ask which one.

2. `python -m mig convert <TABLE>`. If it prints `REFUSED`, show the message and stop: usually the
   owner has not approved yet (see `/pending`), or the analysis changed after approval.

3. Use the **converter** subagent. Prompt: "Convert <TABLE>. Your task file is
   records/<TABLE>/task_convert.json." Pass along any note the person gave. Wait for it to finish.

4. `python -m mig record-conversion <TABLE>`.
   If it prints `conversion rejected` with problems, send the list to the converter subagent
   ("Fix these problems for <TABLE>: ...") and run record-conversion again. Stop after two failed
   rounds and show the problems to the person.

5. Report briefly: the jobs written, the test count and result, items covered without a test and why.

## Closing block

The `mig` command prints an `ACTION NEEDED` block (a person must decide or check) or a `NEXT STEP`
block. End your answer with that block, word for word, as the last thing the person reads. After a
conversion it is `ACTION NEEDED - REVIEW`: an engineer reviews and signs off; never sign off yourself.
