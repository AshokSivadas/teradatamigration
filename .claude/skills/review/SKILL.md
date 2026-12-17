---
name: review
description: Independently review one converted table - prepare the task, have the reviewer agent check every job, column, join, filter, gap and flag against the Teradata code, and check the review is complete. Never signs off. Use for "/review <SCHEMA.TABLE>" or when asked to review a conversion.
argument-hint: "<SCHEMA.TABLE>"
---

# /review

Three steps: the coordinator prepares the task, the reviewer agent writes `review.json`, the
coordinator checks it is complete. Sign-off is a person's: you never run `record-review`.

## Steps

1. If no table was given, ask which one.

2. `python -m mig review <TABLE>`. If it prints `REFUSED`, show it and stop (not converted yet, or the
   code changed after record-conversion: run record-conversion again).

3. Use the **reviewer** subagent (never the converter, and never review in this session yourself:
   the review must not share the converter's reasoning). Prompt: "Review <TABLE>. Your task file is
   records/<TABLE>/task_review.json." Wait for it to finish.

4. `python -m mig check-review <TABLE>`. If it prints `review incomplete`, send the problems to the
   reviewer subagent and run check-review again. Stop after two failed rounds and show the problems.

5. Report: verdict counts, and every mismatch with its severity.

## Closing block

`check-review` prints `ACTION NEEDED - FIX` (mismatches: /convert with them as the note, then /review)
or `ACTION NEEDED - REVIEW SIGN-OFF` (an engineer reads review.json and runs record-review in their own
terminal). End your answer with that block, word for word. Never sign off yourself.
