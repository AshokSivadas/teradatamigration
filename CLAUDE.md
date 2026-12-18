# Teradata to PySpark migration accelerator (mig)

Converts Teradata BTEQ scripts, stored procedures and Informatica loads into PySpark jobs, one table at
a time, with a coordinator (`mig`) that keeps the steps in order, records every decision, and refuses
anything a gate cannot check.

**Principle: Python tools decide facts, agents propose, people approve.** The scan, the gates and the
reconciliation are deterministic Python. Agents write proposals into the one file their step owns.
Approvals and decision overrides are human-only.

## Where things are

| Path | What | Written by |
|---|---|---|
| `mig/` | Coordinator: `cli.py`, `scanner/`, `analysis.py`, `conversion.py`, `review.py`, `correct.py`, `override.py`, `plan.py`, `pending.py`, `state.py`, `evidence.py`, `validation.py`, `export.py`, `runner.py`, `aws.py`, `reconcile.py` | Engineers |
| `config.yaml` | Source repos (local clones), domain owners | Engineers |
| `overrides/overrides.yaml` | People's corrections to discovery | `mig correct` only |
| `estate/` | Scan outputs for the whole estate | `mig scan` only |
| `records/<TABLE>/scan.json`, `mapping.csv`, `column_lineage.csv` | One table's discovery record | `mig scan` only |
| `records/<TABLE>/discovery.json` | The registered record | `mig register` only |
| `records/<TABLE>/analysis.json` | The analysis | designer agent |
| `records/<TABLE>/validation.yaml` | How the table is compared with Teradata | drafted by `mig validation`, completed by an engineer, approved by the owner |
| `exports/<TABLE>/<date>/` | Teradata exports (not in Git) | `mig export` only |
| `runs/` | Input tables and shadow snapshots of the parallel run (not in Git) | `mig load-inputs`, `mig run` only |
| `output/pyspark/<TABLE>/` | Jobs, tests, `coverage.json`, notes | converter agent; `review.json` by the reviewer; `conversion_record.json` by `mig record-conversion` |
| `state.db` | Stages, decisions, scans | `mig` commands only (not in Git) |
| `sample/teradata/` | Copy of the source estate, for tests | nobody |
| `sample/pyspark_example/` | Hand-checked example job, used by the reconcile tests | engineers |
| `showcase/points_ledger/` | Showcase inputs and the hand-checked expected Teradata output (not a Teradata run) | engineers; `expected/` and `teradata_seed.sql` by `reference_model.py` |

The source estate itself is in a separate repository (`teradata-informatica-repo`), cloned next to this
one. Citations use `<repo>@<commit>:<path>:<start>-<end>`.

## The steps

`/scan` → `/correct` (only if a discovery fact is wrong) → `mig plan` → `/register` → `/analyse` →
owner approves (human, own terminal) → `/convert` → `/review` → `/reconcile` (validation file, owner approves
it, `mig run`, export, compare) → cutover.
`/pending` shows what is waiting on whom at any time. `/override` changes an analysis (a person records it).

## Rules

- Conversion rules are in `.claude/skills/teradata-to-pyspark/SKILL.md`. There is no `framework/`,
  `td_eq` or `td_compat` in this repository: describe and write behaviour with plain PySpark as the
  skill says (case-insensitive keys compared as `lower(rtrim(col))` on both sides).
- Never edit files owned by a `mig` command; the hooks in `.claude/hooks/` block it. Use the command.
- Never run `mig approve`, `approve-validation`, `reject`, `record-review` or `mig override ... --apply`;
  they are human-only.
  A `mig override` preview (without `--apply`) is fine: it writes nothing.
- The review must be independent: use the reviewer subagent, never review a conversion in the session
  that converted it, and do not read the converter's notes or coverage claims when reviewing.
- Never weaken a test or a gate to make something pass; report the problem. This includes the validation
  file: never add an ignored column or a tolerance to make a reconciliation pass.
- Teradata credentials only from `TD_HOST`, `TD_USER`, `TD_PASSWORD` in the environment; never ask for them.
- When a `mig` command prints an `ACTION NEEDED` block (a person must decide or check) or a `NEXT STEP`
  block, end your answer with it word for word. Never take the action a person must take.
- Run `python -m pytest -q` before committing (tests, output, sample/pyspark_example).
