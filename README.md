# Teradata-to-PySpark migration accelerator: starter code

This is the working skeleton of the accelerator described in the document
"Agentic Teradata-to-PySpark migration accelerator: explained".
It contains the coordinator (`mig`), the record formats, the three Claude Code agents,
the shared conversion rules, and tests. Discovery scanning (your sqlglot prototype)
plugs in by writing `discovery.json` files in the format in `schemas/`.

## Where each file goes

```text
teradata-pyspark-accelerator/
  README.md
  requirements.txt
  config.yaml
  mig/__init__.py
  mig/__main__.py
  mig/cli.py              the coordinator commands
  mig/state.py            decisions, status and owners tables (SQLite for the demo)
  mig/hashing.py          fingerprints
  mig/evidence.py         checks every evidence citation exists at its commit
  mig/reconcile.py        compares old and new outputs (PySpark)
  schemas/discovery.schema.json
  schemas/analysis.schema.json
  overrides/discovery.yaml
  records/DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR/discovery.json   sample record
  .claude/agents/designer.md
  .claude/agents/converter.md
  .claude/agents/reviewer.md
  .claude/skills/teradata-to-pyspark/SKILL.md
  .claude/commands/analyse.md
  .claude/commands/convert.md
  .claude/commands/review.md
  tests/test_flow.py
  tests/test_reconcile.py
```

## Set up (Windows, VS Code terminal)

```powershell
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
python -m pytest -q          # 8 tests; the 2 reconciliation tests need Java for PySpark
```

Edit `config.yaml`: point `repos` at your local clone of the Teradata scripts repository,
and set the owner for each schema.

## One table, end to end

```powershell
python -m mig init
python -m mig register records/DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR/discovery.json --wave 1

python -m mig analyse DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR
#   in Claude Code:  /analyse DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR
python -m mig record-analysis DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR

python -m mig approve DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR --as loyalty.owner

#   in Claude Code:  /convert DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR
python -m mig record-conversion DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR

#   in Claude Code:  /review DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR
python -m mig record-review DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR --as ashok

python -m mig reconcile DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR --old exports/td_booking --new shadow/booking --keys BOOKING_ITEM_ID
python -m mig status
python -m mig history DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR
```

## Corrections

| What is wrong | Do this |
| --- | --- |
| Agent missed something | `python -m mig analyse <TABLE> --note "..."`, then `/analyse` again |
| You disagree with the decision | `python -m mig override <TABLE> disposition=RETIRE --as <you> --reason "..."` |
| Discovery got a fact wrong | Add it to `overrides/discovery.yaml`, then `register` again |
| Generated code is wrong | Edit it, commit, and create `output/pyspark/<TABLE>/.human_edited` so re-runs propose instead of overwrite |
| The mistake will repeat | Add a numbered rule to `.claude/skills/teradata-to-pyspark/SKILL.md` |

## What the coordinator enforces

- Steps run only in order; anything else prints `REFUSED` with the reason.
- An analysis is recorded only if it matches the schema and every citation exists at its commit.
- Only the owner mapped to a table's schema can approve or reject it.
- `convert` is refused unless the latest decision approves the current analysis fingerprint.
- An override is locked as human-made, keeps the earlier version in `history/`, and needs approval again.
- Decisions can be added but never edited or deleted.

## Demo shortcuts, to replace for production

- `--as <user>` stands in for company login (SSO).
- SQLite stands in for PostgreSQL.
- Records live in the repository; production can move them to Amazon S3.
