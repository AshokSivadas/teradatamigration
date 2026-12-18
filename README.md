# Teradata-to-PySpark migration accelerator (handover design)

A coordinator (`mig`), three Claude Code agents and a shared rules skill that move Teradata BTEQ
scripts and stored procedures to PySpark, one table at a time, with evidence-backed decisions,
owner approvals and reconciliation before anything is switched off.

The sample estate is a separate repository (`teradata-informatica-repo`, copied in `sample/teradata/`
for the tests). `records/DM_LOYALTY.POINTS_LEDGER/` is a real analysis made by the designer agent and
recorded through the gate. `sample/pyspark_example/` is a hand-checked PySpark job for
`DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR`, used to test reconciliation against expected Teradata output.

## Repository layout

```text
mig/                     coordinator and tools
  cli.py                 the mig commands (step order, gates, decisions)
  correct.py             mig correct: checked, previewed changes to overrides/overrides.yaml (discovery)
  override.py            mig override: checked, previewed changes to an analysis
  analysis.py            the analyse task and the record-analysis checks
  conversion.py          the convert task, the record-conversion checks, file fingerprints
  review.py              the review task and the check-review / record-review checks
  plan.py                mig plan: proposed migration waves
  pending.py             mig pending: what is waiting on people, and on whom
  scanner/               estate scan: every repo in config.yaml -> one lineage graph
    estate.py            inventory, graph, levels, flags, records, diff
    mapping.py           column mapping (source-to-target) for BTEQ and procedures
    lineage.py           end-to-end column lineage across tables
    code.py              BTEQ / SQL scripts and stored procedures
    informatica.py       PowerCenter workflow exports (XML)
    orchestration.py     Azkaban jobs and shell scripts
    ddl.py, sql.py       DDL columns, statement splitting and parsing
  state.py               decisions (insert-only), status, owners
  evidence.py            checks every citation exists at its commit
  validation.py          the validation file: draft, checks, approval status
  export.py              Teradata table -> Parquet for one run date (credentials from env)
  runner.py              runs the reviewed jobs for one run date (local, or as the AWS Glue script)
  aws.py                 mig run --on aws: upload, Glue job, wait, download
  reconcile.py           compares the Teradata export with the PySpark output (PySpark)
  hashing.py             fingerprints
CLAUDE.md                project rules Claude Code loads in this repository
schemas/                 discovery and analysis record formats
.claude/agents/          designer.md, converter.md, reviewer.md
.claude/skills/convert/SKILL.md               /convert: task, converter agent, record-conversion
.claude/skills/review/SKILL.md                /review: task, reviewer agent, check-review (never signs off)
.claude/skills/reconcile/SKILL.md             /reconcile: validation file, export, compare, explain
.claude/skills/analyse/SKILL.md               /analyse: task, designer agent, record-analysis
.claude/skills/pending/SKILL.md               /pending: what is waiting on people
.claude/skills/teradata-to-pyspark/SKILL.md   shared conversion rules
.claude/skills/scan/SKILL.md                  /scan: run the estate scan and explain it
.claude/skills/register/SKILL.md              /register: put scanned tables into the workflow
.claude/skills/correct/SKILL.md               /correct: record a person's correction to discovery
.claude/skills/override/SKILL.md              /override: preview a person's change to an analysis
.claude/hooks/, .claude/settings.json         block agents from editing files owned by mig commands
.github/CODEOWNERS                            owners who must review overrides, schemas, config, hooks
overrides/overrides.yaml the one file of human corrections to discovery, read by /scan
estate/                  scan outputs: inventory.csv, tables.csv, mapping.csv, column_lineage.csv, graph.json, scan_diff.json
sample/teradata/         copy of teradata-informatica-repo, used by the tests
sample/pyspark_example/  example PySpark job and tests (older job layout), used by the reconcile tests
sample/run_sample.py     runs the example job offline against the seed data
scripts/run_on_teradata_trial.py   runs the sample against a live Teradata system
records/<table>/         scan, discovery and analysis records (with history); validation.yaml
exports/<table>/<date>/  Teradata exports for the parallel run (not in Git)
runs/                    inputs and shadow snapshots of mig run (not in Git)
output/pyspark/<table>/  converter's jobs, tests, coverage and notes; review; reconciliation runs
tests/                   coordinator, reconciliation and sample tests
docs/examples/           example files of a step (test output, labelled as such)
showcase/points_ledger/  showcase data: inputs and hand-checked expected Teradata output for POINTS_LEDGER
```

## Set up

```bash
python -m venv .venv
source .venv/bin/activate            # Windows: .venv\Scripts\activate
pip install -r requirements.txt
git clone https://github.com/AshokSivadas/teradata-informatica-repo ../teradata-informatica-repo
python -m pytest -q                  # 111 tests; Spark tests need Java
```

## Migrate one table

```bash
python -m mig init
python -m mig scan --as <you> [--table <TABLE>]   # in Claude Code: /scan [<TABLE>]
python -m mig plan                            # proposed waves -> estate/wave_plan.csv
python -m mig register <TABLE> [<TABLE> ...] --wave 1   # in Claude Code: /register <TABLE> --wave 1
#                                               in Claude Code: /analyse <TABLE>  (does the next three)
python -m mig analyse <TABLE>                 # task for the designer agent
#                                               designer agent writes records/<TABLE>/analysis.json
python -m mig record-analysis <TABLE>         # gate: checks and records it
python -m mig approve <TABLE> --as <owner>    # demo stand-in for SSO
#                                               in Claude Code: /convert <TABLE>  (does the next three)
python -m mig convert <TABLE>                 # task from the approved analysis
#                                               converter agent writes output/pyspark/<TABLE>/
python -m mig record-conversion <TABLE>       # gate: checks, runs the tests, fingerprints the files
#                                               in Claude Code: /review <TABLE>  (does the next three)
python -m mig review <TABLE>                  # task for the reviewer agent
#                                               reviewer agent writes output/pyspark/<TABLE>/review.json
python -m mig check-review <TABLE>            # complete and consistent? signs nothing off
python -m mig record-review <TABLE> --as <engineer>   # a person signs off
#                                               in Claude Code: /reconcile <TABLE>
python -m mig validation <TABLE>              # drafts + checks records/<TABLE>/validation.yaml
python -m mig approve-validation <TABLE> --as <owner>   # the owner approves it (human-only)
python -m mig export <TABLE> --run-date YYYY-MM-DD      # TD_HOST/TD_USER/TD_PASSWORD from env
python -m mig reconcile <TABLE> --run-date YYYY-MM-DD --new <PySpark output>
python -m mig status
python -m mig pending [--as <person>]         # what is waiting on people; in Claude Code: /pending
```

### Who is waiting on what

`python -m mig pending` (or `/pending`) lists, from `state.db`, everything waiting on a person:

| Table is at | Waiting on | Action |
| --- | --- | --- |
| discovered | engineers | analyse (marked RE-APPROVE if it was approved before and its record changed) |
| analysed, latest decision proposed | the domain's owner (`config.yaml` owners) | approve or reject |
| analysed, latest decision rejected | engineers | rework the analysis with the owner's reason as a note |
| approved | engineers | convert |
| converted | engineers | review |
| reviewed / in parallel run, no or incomplete validation file | engineers | draft and complete it (`mig validation`) |
| reviewed / in parallel run, validation file not approved as it is | the owner | approve the validation file |
| reviewed / in parallel run | engineers | next reconciliation run, or investigate differences |
| reconciled | the owner, with the business | cutover decision, taken outside this tool; the parallel run continues meanwhile; blockers listed (tables sharing the loading code, readers still in Teradata) |

`--as <owner>` shows only that owner's decisions; `--as engineers` the team's tasks. Every command that
moves a table (`scan`, `register`, `record-analysis`, `approve`, `reject`, `override`,
`record-conversion`, `record-review`, `reconcile`) ends with one line, for example
`Waiting on people: 1 approval(s) (loyalty.owner 1); 2 engineer task(s)`. Nothing is sent to anyone
yet: people see it when they run a command or `/pending`.

Every step also ends with a block for the table it moved. `ACTION NEEDED` when a person must decide or
check, `NEXT STEP` when nobody's judgement is needed:

| After | Block |
| --- | --- |
| `scan`, a registered table's record changed | ACTION NEEDED - RE-APPROVAL (analyse again; the owner approves again) |
| `correct --apply` | ACTION NEEDED - CODE OWNER REVIEW (pull request) |
| `record-analysis` | ACTION NEEDED - HUMAN REVIEW or APPROVAL (the owner) |
| `reject` | ACTION NEEDED - REWORK (an engineer writes the note, then /analyse) |
| `override` | ACTION NEEDED - APPROVAL (the owner) |
| `record-conversion` | ACTION NEEDED - REVIEW (run /review; an engineer signs off) |
| `check-review` | ACTION NEEDED - FIX (mismatches) or REVIEW SIGN-OFF (an engineer runs record-review) |
| `validation` with problems | ACTION NEEDED - VALIDATION FILE (an engineer completes it) |
| `validation` with no problems | ACTION NEEDED - VALIDATION APPROVAL (the owner) |
| `reconcile` with differences | ACTION NEEDED - INVESTIGATE |
| `reconcile` reaching the clean runs needed | ACTION NEEDED - CUTOVER DECISION (the owner with the business, outside this tool) |
| `register`, `approve`, `approve-validation`, a clean reconcile run | NEXT STEP (no human decision needed) |

The skills and commands end their answer with that block, word for word.

## Scan

`python -m mig scan` (or `/scan` in Claude Code) reads every repository listed under `repos` in
`config.yaml` in one pass and builds one lineage graph.

| Step | Output |
| --- | --- |
| Inventory: every file, classified (DDL, BTEQ, procedure, Informatica XML, Azkaban job, shell; seed data skipped) | `estate/inventory.csv` |
| Parse: per file, what it writes, reads and calls, with line numbers | inside `estate/graph.json` |
| Graph: writes, reads, calls (job -> script -> BTEQ -> procedure; job -> workflow -> session -> mapping), depends_on, triggers | `estate/graph.json` |
| Levels: longest path from a source (L0), any depth; cycles grouped at one level | `estate/tables.csv` |
| Flags: `no_producer_found`, `external_source`, `multiple_producers`, `control_table`, `no_consumer`, `cycle`, `incremental`, `unparsed_in_producer`, `dynamic_sql_in_producer`, `not_scheduled`, `no_ddl` | `estate/tables.csv` |
| Records: one discovery record per produced table, with chain, reads, upstream and flags | `records/<TABLE>/scan.json` |
| Column mapping: each target column's source columns, rule, steps (volatile tables, subqueries, Informatica expressions) and the joins and filters that apply; every producer of a table is mapped | `records/<TABLE>/mapping.csv`, `estate/mapping.csv` |
| Column lineage: each target column traced across tables to where its data starts (external source, table with no loader, system value, row count) | `records/<TABLE>/column_lineage.csv`, `estate/column_lineage.csv` |
| Diff: new and removed edges, level and flag changes, changed records | `estate/scan_diff.json` |

Column mapping kinds: `direct` (copied), `derived` (computed), `system` (CURRENT_DATE, a literal, a
parameter), `unresolved` (SELECT *, a column that cannot be placed; flag `mapping_unresolved`),
`not_loaded` (in the DDL, never written; flag `columns_not_loaded`), `unmapped` (no code to map).
Unresolved columns are listed, never guessed. The mapping is part of `scan.json`, so a mapping change
counts as a record change. A table with several producers gets one row per producer for each column,
and its table-level context is tagged with the producer name.

Shared shell scripts that take the BTEQ file or DAG name from the job's arguments (`run_bteq.sh <file>`,
`NAME="$1"` then `bteq/${NAME}.bteq`) are resolved per job.

A registered table whose record changes goes back to `discovered` (its analysis and approval no longer
apply), and every scan is logged in the `scans` table of `state.db`. A loader found later is added either as
code (add its repo to `config.yaml`) or in `overrides/overrides.yaml`; the next scan picks it up.
Optional inputs: `--columns-csv` (DBC.ColumnsV), `--usage-csv`, `--dbql-csv` (tables written per DBQL,
flags tables written in Teradata whose loader is not in the code).

### Analyse

`mig analyse <TABLE>` writes `records/<TABLE>/task_analyse.json`: the producers, the flags, the number of
mapping rows, the commit to cite, the gap checklist and a template that already lists everything that
must be answered. The designer agent fills it in `records/<TABLE>/analysis.json`:

| Section | One entry for | Values |
| --- | --- | --- |
| `producers` | every producer of the table | `convert`, `merge_into_job`, `replace_with_framework`, `retire`, `rehost`, `keep`, plus the PySpark job name |
| `mapping_review` | every row of the column mapping | `confirmed`, `corrected` (with the right rule and evidence), `unresolved` |
| `flag_decisions` | every flag | what the flag means for this table and what to do about it |

`record-analysis` refuses an analysis that: does not match `schemas/analysis.schema.json`; was made from
an older `discovery.json` (`discovery_hash`); leaves a producer, mapping row or flag unanswered or a
mapping `pending`; corrects a mapping without the rule and evidence; has gaps, an unresolved mapping or
confidence below 0.8 without `needs_human: true`; or cites a line that does not exist at that commit.

`record-analysis` ends with an `ACTION NEEDED` block: `HUMAN REVIEW` (with why: gaps, confidence
below 0.8, unresolved columns) or `APPROVAL`, the owner who must act, the producers, flag decisions,
the first gaps, and the approve and reject commands. `/analyse` ends its answer with that block.

`mig plan` proposes waves: each table goes one wave after the latest of the tables it reads that are
also migrated; tables no job runs are retire candidates; tables read by nothing in the code get a note
to check BI usage; tables that need early attention (dynamic SQL, several producers, unresolved mapping)
are marked. People decide the waves.

### Convert

`mig convert <TABLE>` only works for an approved analysis that is unchanged since approval. It writes
`records/<TABLE>/task_convert.json`: one job per job name in the analysis, each with its producers,
output columns and column mapping (with any corrections), the table-level joins and filters, the
tables it may read, PII, and the items to cover (gaps `G1..`, flag decisions `F:<flag>`).

The converter writes, per job, `job_<job>.py` and `test_<job>.py`, plus `coverage.json` and
`conversion_notes.md`. Each job module defines `TARGET`, `READS`, `OUTPUT_COLUMNS` and `WRITE_MODE`
as literals, a pure `build(inputs, params)` over input DataFrames, and `main()`.

`record-conversion` refuses unless: every approved job and its tests exist; the constants are there
and `TARGET` is the table; `READS` holds only tables discovery found; `OUTPUT_COLUMNS` has every mapped
column and nothing outside the target; every gap and flag has a test in `coverage.json` that exists,
or a written reason it cannot be tested; `conversion_notes.md` exists; and the tests pass. It then
saves a fingerprint of the files (`conversion_record.json`). `record-review` refuses if any file
changed after that, so the review is of the code that will run.

### Review

`mig review <TABLE>` (only for a converted table whose code is unchanged since `record-conversion`)
writes `records/<TABLE>/task_review.json` with a template listing every job, every column mapping row,
every table-level join or filter, and every gap and flag. The reviewer agent works independently: it
does not read the converter's notes or coverage claims, only the Teradata code, the approved analysis
and the jobs. It gives a verdict on every entry, citing Teradata lines (checked against the repository)
and job lines (checked against the file), and lists every mismatch with expected, found and severity.

`check-review` (the agent's check) and `record-review` (a person's sign-off) refuse a review that
is of other code (`conversion_fingerprint`), leaves anything unreviewed or pending, cites lines that do
not exist, or says mismatch without listing it. `record-review` also refuses any mismatch: the table
goes back to `/convert` (allowed from `converted`) with the mismatches as the note. Sign-off is
human-only: a hook stops Claude from running `record-review`.

### Overriding an analysis

Discovery facts are corrected with `/correct` (`mig correct`); an analysis is changed with
`/override` (`mig override`). Both preview first and write only with `--apply`.

| Change | Example |
| --- | --- |
| Top-level fields | `disposition=RETIRE approach=not_applicable confidence=0.9 needs_human=false summary="..."` |
| A producer | `producer SP_ACCRUE_FLIGHT_POINTS action=merge_into_job job=points_ledger` |
| A column's mapping | `column POINTS producer=SP_ACCRUE_FLIGHT_POINTS verdict=corrected rule="..." evidence=<citation>` |
| A flag decision | `flag incremental decision="..."` |
| Gaps, reasons, evidence | `add_gap "..."`, `remove_gap 3`, `add_reason "..."`, `add_evidence <citation>` |

The changed analysis must pass every `record-analysis` check (schema, every producer, column and flag
answered, a corrected column has a rule and evidence, citations exist, not made from an older
discovery). `--apply` (human-only: the hook blocks Claude) saves the old version in `history/`, records
an `overridden` decision with the person, the reason and the list of changes, locks the analysis as
human-made, and puts the table back to `analysed` for the owner to approve this version.

### Corrections and the register gate

| Step | Reads | Does |
| --- | --- | --- |
| `/scan` | the code, `config.yaml`, `overrides/overrides.yaml` | builds the graph, applies the overrides, writes `scan.json` |
| `register` | one `scan.json` | checks it against `schemas/discovery.schema.json`; if valid, writes `discovery.json` and sets the table to `discovered` |

Corrections are made with `python -m mig correct` (or `/correct`), which previews the impact before
writing. `overrides/overrides.yaml` has three sections: `sources` (tables confirmed as true sources), `edges`
(loaders outside the scanned code) and `tables` (one table's `add_reads`, `remove_reads`, `add_pii`).
Every entry needs `author` and `reason`; `/scan` refuses the file otherwise. What it can and cannot
change is listed in [overrides/README.md](overrides/README.md). Table corrections change the
graph too, so levels, lineage and downstream records follow them.

## Run the sample against Teradata

```bash
export TD_HOST=... TD_USER=... TD_PASSWORD=...   # never commit these
python scripts/run_on_teradata_trial.py --setup --run-date 2026-12-15
python sample/run_sample.py          # example job on the seed data -> sample/out/old and sample/out/new
```

`tests/test_sample.py` checks the example job against `sample/expected_teradata_output.csv` and that
reconciliation catches a case-sensitive join. `mig reconcile` itself runs only for a table that has
been through review in the workflow.

## Parallel run and reconciliation

1. `mig validation <TABLE>` drafts `records/<TABLE>/validation.yaml` from the discovery record:
   one segment per producer when every producer writes a fixed key prefix (`'FLT-' || ...`), and
   clock columns (CURRENT_TIMESTAMP, CURRENT_DATE) proposed as ignored. An engineer names the key
   (and a `scope`, if the comparison is per day). The command checks every rule: keys and columns
   exist, every ignored column has a reason, tolerances only on numeric columns, segments on a key
   column, the scope is a plain predicate with at most a `{run_date}` placeholder.
2. The owner approves it: `mig approve-validation`. The approval is of the file's content; any change
   to keys, ignored columns, tolerances, segments or scope needs approval again.
3. `mig export <TABLE> --run-date D` reads the table (with the scope) through `teradatasql`, using
   `TD_HOST`, `TD_USER`, `TD_PASSWORD` from the environment only, and writes Parquet plus
   `_export_manifest.json` (query, run date, row count; no data) to `exports/<TABLE>/<D>/teradata`.
   An export is never overwritten.
   Without a Teradata system, `mig export <TABLE> --run-date D --from-file <csv>` loads a baseline
   file instead (for example `showcase/points_ledger/expected/`): same format, typed from the DDL,
   but the manifest says `source: file`, and every reconcile run against it prints and records
   that the baseline is a file, not a Teradata run.
   The PySpark side: `mig run <TABLE> --run-date D [--param batch_id=101] [--on aws]` runs the
   reviewed jobs (refused if the code changed after review) and writes the shadow table as it
   stands after that date to `runs/shadow/<TABLE>/<D>/`. Each date starts from the previous date's
   snapshot, so a re-run never stacks rows twice. Inputs: `mig load-inputs --from <folder>` loads
   `<SCHEMA.TABLE>.csv` files, typed from their scan records (showcases and tests). With `--on aws`
   the same runner is the script of an AWS Glue job under the Unified Studio project's role
   (`aws:` in config.yaml); the snapshot is downloaded for reconcile.
4. `mig reconcile <TABLE> --run-date D [--new <PySpark output>]` refuses an export whose row count
   differs from its manifest, then compares. Teradata facts come from discovery and cannot be
   switched off: text compared with trailing spaces trimmed, NOT CASESPECIFIC columns in lower case,
   PII columns shown only as a short hash. A run is clean only with the same columns, no missing,
   extra or differing rows, no duplicate keys on either side, every row in a segment, and at least
   one row. Each run is added to `output/pyspark/<TABLE>/reconciliation.json`.
5. The table is `reconciled` after `clean_runs_required` clean runs (config.yaml) on different run
   dates in a row, with the same approved validation file. A difference, or a changed file, starts
   the count again. Then the owner decides the cutover with the business, outside this tool. Until
   then the parallel run continues: `export` and `reconcile` still run on a reconciled table, and one
   difference sends it back to `in_parallel_run`. `/pending` lists what a cutover of the table alone
   would break: tables that share its loading code, and tables still in Teradata that read it.

## Corrections

| Problem | Do this |
| --- | --- |
| Agent missed something | `python -m mig analyse <TABLE> --note "..."`, then `/analyse` again |
| You disagree with the analysis | `python -m mig override <TABLE> <changes>` to preview (or `/override`), then add `--as <you> --reason "..." --apply` |
| Discovery got a fact wrong | `python -m mig correct ...` (or `/correct`): preview, `--apply`, `/scan`, then register again |
| `register` refused a record | Fix the scanner (shape bug) or `overrides/overrides.yaml` (wrong fact), run `/scan`; never edit `scan.json` |
| Generated code is wrong | Edit and commit it; create `.human_edited` in its folder |
| The mistake will repeat | Add a numbered rule to `.claude/skills/teradata-to-pyspark/SKILL.md` |

## Not built yet

Stage handovers and open items (specified in the design document), the approval screen with SSO,
PostgreSQL state, cutover and decommission scripts, column mapping for views and dynamic SQL, Informatica mapplets and
reusable transformations, Azkaban `.flow` files, tables named in dynamic SQL.
