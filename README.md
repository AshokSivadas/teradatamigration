# Teradata-to-PySpark migration accelerator (handover design)

A coordinator (`mig`), three Claude Code agents and a shared rules skill that move Teradata BTEQ
scripts and stored procedures to PySpark, one table at a time, with evidence-backed decisions,
owner approvals and reconciliation before anything is switched off.

A worked sample is included: `DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR`, taken from discovery to its
first clean reconciliation run. See [sample/RUN_LOG.md](sample/RUN_LOG.md).

## Repository layout

```text
mig/                     coordinator and tools
  cli.py                 the mig commands (step order, gates, decisions)
  scan.py                scanner: BTEQ, DDL, Azkaban, shell scripts -> discovery records
  state.py               decisions (insert-only), status, owners
  evidence.py            checks every citation exists at its commit
  reconcile.py           compares old and new outputs (PySpark)
  hashing.py             fingerprints
schemas/                 discovery and analysis record formats
.claude/agents/          designer.md, converter.md, reviewer.md
.claude/commands/        /analyse, /convert, /review
.claude/skills/teradata-to-pyspark/SKILL.md   shared conversion rules
sample/teradata/         sample Teradata objects: DDL, seed, BTEQ, Azkaban job, shell scripts
sample/run_sample.py     runs the sample parallel run offline
sample/RUN_LOG.md        the recorded sample run
scripts/run_on_teradata_trial.py   runs the sample against a live Teradata system
records/<table>/         scan, discovery and analysis records (with history)
output/pyspark/<table>/  generated job, tests, notes, review, reconciliation runs
tests/                   coordinator, reconciliation and sample tests
```

## Set up

```bash
python -m venv .venv
source .venv/bin/activate            # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python -m pytest -q tests output     # 18 tests; Spark tests need Java
```

## Migrate one table

```bash
python -m mig init
python -m mig.scan --root sample/teradata --repo-name accelerator-sample --out records
python -m mig register records/<TABLE>/scan.json --wave 1
python -m mig analyse <TABLE>                 # then in Claude Code: /analyse <TABLE>
python -m mig record-analysis <TABLE>
python -m mig approve <TABLE> --as <owner>    # demo stand-in for SSO
#                                               in Claude Code: /convert <TABLE>
python -m mig record-conversion <TABLE>
#                                               in Claude Code: /review <TABLE>
python -m mig record-review <TABLE> --as <engineer>
python -m mig reconcile <TABLE> --old <teradata export> --new <shadow output> --keys <KEY>
python -m mig status
```

## Run the sample against Teradata

```bash
export TD_HOST=... TD_USER=... TD_PASSWORD=...   # never commit these
python scripts/run_on_teradata_trial.py --setup --run-date 2026-12-15
python sample/run_sample.py
python -m mig reconcile DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR --old sample/out/old --new sample/out/new --keys BOOKING_ITEM_ID
```

## Corrections

| Problem | Do this |
| --- | --- |
| Agent missed something | `python -m mig analyse <TABLE> --note "..."`, then `/analyse` again |
| You disagree with the decision | `python -m mig override <TABLE> disposition=RETIRE --as <you> --reason "..."` |
| Discovery got a fact wrong | Add it to `overrides/discovery.yaml`, then register again |
| Generated code is wrong | Edit and commit it; create `.human_edited` in its folder |
| The mistake will repeat | Add a numbered rule to `.claude/skills/teradata-to-pyspark/SKILL.md` |

## Not built yet

Stage handovers and open items (specified in the design document), the approval screen with SSO,
PostgreSQL state, cutover and decommission scripts.
