# Showcase runbook: DM_LOYALTY.POINTS_LEDGER, end to end

Every command in order, from a fresh clone to a reconciled table. Run from the root of
`teradatamigration`. Lines marked **(person)** are human-only decisions: type them yourself, in your own
terminal. Claude Code refuses to run them.

The Teradata side is the hand-checked baseline in `expected/` (see `README.md`), **not a Teradata run**;
every export and reconcile says so in its output.

## 0. Prerequisites (once)

| What | Why |
| --- | --- |
| Linux, macOS, or **WSL2 on Windows** | Spark writes Parquet locally; on plain Windows that needs extra Hadoop binaries (winutils) |
| Python 3.11+ and Java 17 | PySpark needs Java |
| Claude Code | `/convert` and `/review` |
| For AWS only: an AWS CLI login (`aws configure sso`) | `--on aws` uses your profile; no keys in any file |

```bash
git clone https://github.com/AshokSivadas/teradatamigration
git clone https://github.com/AshokSivadas/teradata-informatica-repo      # next to it: config.yaml expects ../
cd teradatamigration
pip install -r requirements.txt
python -m pytest -q                                                        # all tests pass
```

For the showcase, set `clean_runs_required: 3` in `config.yaml` (there are 3 clean run dates; the
default is 10).

## 1. State and analysis

`state.db` is not in Git, so a fresh clone starts empty. The analysis itself is in Git.

```bash
python -m mig init
python -m mig register DM_LOYALTY.POINTS_LEDGER --wave 3
python -m mig record-analysis DM_LOYALTY.POINTS_LEDGER                    # prints ACTION NEEDED - HUMAN REVIEW
```

Read `records/DM_LOYALTY.POINTS_LEDGER/analysis.json`, especially the 16 gaps. Then:

```bash
python -m mig approve DM_LOYALTY.POINTS_LEDGER --as loyalty.owner --reason "showcase: analysis read, gaps accepted"   # (person)
```

## 2. Convert and review (Claude Code)

```
/convert DM_LOYALTY.POINTS_LEDGER
```

It writes the two jobs, their tests and `coverage.json` under `output/pyspark/DM_LOYALTY.POINTS_LEDGER/`,
runs the tests and records the conversion. Then, in a **new** Claude Code session (the review must not
see the converter's reasoning):

```
/review DM_LOYALTY.POINTS_LEDGER
```

If it prints `ACTION NEEDED - FIX`, run `/convert` again with the mismatches, then `/review`. When it
prints `ACTION NEEDED - REVIEW SIGN-OFF`, read `review.json`, then:

```bash
python -m mig record-review DM_LOYALTY.POINTS_LEDGER --as <your name>    # (person)
```

## 3. Validation file

```bash
python -m mig validation DM_LOYALTY.POINTS_LEDGER
```

It drafts `records/DM_LOYALTY.POINTS_LEDGER/validation.yaml`: segments `FLT-` and `PTX-` (one per
procedure) and `LOAD_TS` ignored (set from the clock). Edit one line, the key:

```yaml
keys:
- LEDGER_ID
```

```bash
python -m mig validation DM_LOYALTY.POINTS_LEDGER                        # no problems -> VALIDATION APPROVAL
python -m mig approve-validation DM_LOYALTY.POINTS_LEDGER --as loyalty.owner --reason "key LEDGER_ID, LOAD_TS is the clock"   # (person)
```

## 4. Parallel run: three clean run dates

Load the showcase inputs once:

```bash
python -m mig load-inputs --from showcase/points_ledger/inputs
```

Then for each run date, with the partner batch of that date (`inputs/runs.csv`):

| Run date | Batch |
| --- | --- |
| 2026-12-16 | 101 |
| 2026-12-17 | 102 |
| 2026-12-18 | 103 |

```bash
D=2026-12-16; B=101
python -m mig run DM_LOYALTY.POINTS_LEDGER --run-date $D --param batch_id=$B
python -m mig export DM_LOYALTY.POINTS_LEDGER --run-date $D \
    --from-file showcase/points_ledger/expected/points_ledger_after_$D.csv
python -m mig reconcile DM_LOYALTY.POINTS_LEDGER --run-date $D
```

Expected: `CLEAN` each time, rows 7, 12 and 16, both segments matching. After 2026-12-18 the table is
`reconciled`, and `/pending` shows:

- `ACTION NEEDED - CUTOVER DECISION`: a business decision, taken outside this tool;
- the blockers: `POINTS_BALANCE` shares the loading code and reads the ledger.

What makes these clean is the converted code handling every trap in `README.md`. If a run is not clean,
the reconcile output names the segment, the column and sample keys (MEMBER_ID as `#hash`): fix the job
with `/convert` and `/review`, then run that date again.

## 5. Run date 2026-12-19: the decision point

```bash
D=2026-12-19; B=104
python -m mig run DM_LOYALTY.POINTS_LEDGER --run-date $D --param batch_id=$B
python -m mig export DM_LOYALTY.POINTS_LEDGER --run-date $D \
    --from-file showcase/points_ledger/expected/points_ledger_after_$D.csv
python -m mig reconcile DM_LOYALTY.POINTS_LEDGER --run-date $D
```

In batch 104 one row has no `TXN_TS`. Teradata loads **none** of the batch and reports no error (the
EXIT HANDLER swallows it). What the PySpark job does depends on the owner's answer to analysis gaps 7
and 8:

| The job... | Reconcile | Meaning |
| --- | --- | --- |
| behaves like Teradata (loads nothing from the batch) | CLEAN | Teradata's behaviour kept, on purpose |
| loads TX5011 and skips TX5012 | 1 extra PTX row; back to `in_parallel_run` | Better behaviour, but different: the owner accepts it in writing |
| fails the run | `mig run` reports the failure | The failure is now visible; someone must fix the data |

This is the point of the showcase: the tool finds the difference, and a person decides.

## 6. Controls to show

| Try | Result |
| --- | --- |
| Edit a job file after review, then `mig run` | Refused: "the code changed after record-conversion and review" |
| Add a tolerance or ignored column to `validation.yaml`, then `mig reconcile` | Refused until the owner approves the file again |
| Ask Claude Code to approve anything | Refused by the hooks |
| `mig export` the same date twice | Refused: exports are never overwritten |
| `python -m mig history DM_LOYALTY.POINTS_LEDGER` | Every decision with who, when and which version |

## 7. The same run on AWS

Fill in `aws:` in `config.yaml` (region, bucket, the Unified Studio project's IAM role), log in with
`aws configure sso`, then use the same commands with `--on aws`:

```bash
python -m mig load-inputs --from showcase/points_ledger/inputs --on aws
python -m mig run DM_LOYALTY.POINTS_LEDGER --run-date 2026-12-16 --param batch_id=101 --on aws
```

`mig run --on aws` runs the jobs as an AWS Glue job under the project's role, waits, and downloads the
result; `export` and `reconcile` are unchanged. Not yet tried against a real AWS account: expect to
fix IAM permissions (S3 read and write on the prefix, Glue job create and run) on the first try.
