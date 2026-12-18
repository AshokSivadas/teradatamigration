---
name: reconcile
description: Prepare and run the parallel-run comparison of one reviewed table with Teradata - draft and check the validation file, export the Teradata table for a run date, compare it with the PySpark output, and explain the result. Use for "/reconcile <SCHEMA.TABLE> [--run-date YYYY-MM-DD] [--new <path>]", or when asked to validate, reconcile or compare a table with Teradata.
argument-hint: "<SCHEMA.TABLE> [--run-date YYYY-MM-DD] [--new <PySpark output>]"
---

# /reconcile

The comparison is done by the coordinator (Python), not by you. You prepare the validation file, run the
commands, and explain the result. You never approve the validation file, never edit `exports/` or
`reconciliation.json`, and never weaken the file to make a run pass.

## Steps

1. `python -m mig validation <TABLE>`. The first time it drafts `records/<TABLE>/validation.yaml` from
   the discovery record: segments per producer (a key prefix such as `'FLT-' || ...`) and clock columns
   (CURRENT_TIMESTAMP, CURRENT_DATE) proposed as ignored. Then it checks the file.

2. If it prints problems, complete the file. Usually only `keys` is missing:
   - Name the key from the code (the column the procedures use to avoid duplicates, for example
     `NOT EXISTS ... WHERE l.LEDGER_ID = ...`) and cite those lines in your answer.
   - Add `scope` only if the person asks for a per-day comparison; say which rows it leaves out.
   - Do not add ignored columns or tolerances on your own. If a difference looks acceptable, show the
     evidence and let the owner decide.
   Run `python -m mig validation <TABLE>` again until it prints no problems.

3. The owner approves it in their own terminal: `python -m mig approve-validation <TABLE> --as <owner>`.
   Any later change to the file needs approval again.

4. For each run date, the person (or the scheduler) runs, with `TD_HOST`, `TD_USER`, `TD_PASSWORD` set
   in the environment:
   `python -m mig export <TABLE> --run-date YYYY-MM-DD`
   `python -m mig run <TABLE> --run-date YYYY-MM-DD [--param batch_id=...] [--on aws]` (the PySpark side),
   then `python -m mig reconcile <TABLE> --run-date YYYY-MM-DD`.
   Never ask for, type or store the Teradata password.
   Without a Teradata system: `python -m mig export <TABLE> --run-date YYYY-MM-DD --from-file <csv>`.
   Always say in your answer that such a run compares with a file, not with Teradata.

5. Explain the result in a few lines: CLEAN or DIFFERENCES FOUND, rows on each side, each segment, and
   each reason. PII appears only as `#hash`; never try to recover it.

## Differences

| Reason | What to do |
|---|---|
| rows missing / extra in PySpark | Compare the job's filters and joins with the Teradata code (case-insensitive keys, NOT EXISTS, run date) |
| values differ in a column | Check the column's rule in the approved analysis; fix the job with `/convert` and `/review` |
| key appears more than once | A join fans out (see the analysis gaps), or the key in the validation file is wrong |
| rows fall in no segment | A producer or prefix is missing from the validation file, or the job writes unexpected rows |
| the columns differ | The job's OUTPUT_COLUMNS do not match the DDL |
| no rows on either side | Wrong run date or scope: an empty comparison proves nothing |

## Closing block

End with the `ACTION NEEDED` or `NEXT STEP` block that the command printed, word for word.
