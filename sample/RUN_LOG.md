# Sample run: DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR

Run offline on 15 Dec 2026, on the sample Teradata objects in `sample/teradata/`, with local Spark.
The Designer, Converter and Reviewer steps were carried out by Claude following the agent files in
`.claude/agents/`, in a chat session rather than through Claude Code's slash commands.
The comparison used the hand-derived expected Teradata output (`sample/expected_teradata_output.csv`),
because the Teradata trial was not reachable from that environment;
`scripts/run_on_teradata_trial.py` replaces it with a real export.

## Commands and output

```text
$ python -m mig init
State ready; 2 owner mapping(s) loaded.

$ python -m mig.scan --root sample/teradata --repo-name accelerator-sample --out records
DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR: reads 2 table(s), 11 statement(s), 0 unparsed, 1 runtime edge(s)

$ python -m mig register records/DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR/scan.json --wave 1
DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR: registered at stage 'discovered'.

$ python -m mig convert DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR            # trying to skip ahead
REFUSED: ... is at stage 'discovered'; this step needs one of ['approved']

$ python -m mig analyse DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR --note "Confirm how mixed-case MEMBER_ID values join"
Task prepared. In Claude Code, run:  /analyse DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR

   Designer agent writes records/DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR/analysis.json

$ python -m mig record-analysis DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR     # 6 citations checked at commit 94243fe
analysis recorded (REPLACE, confidence 0.8).  NEEDS HUMAN REVIEW (see gaps)
Owner to approve: loyalty.owner

$ python -m mig approve DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR --as someone.else
REFUSED: someone.else is not the owner ...; only loyalty.owner can decide

$ python -m mig approve DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR --as loyalty.owner --reason "..."
approved by loyalty.owner for analysis sha256:d71267023b07...

$ python -m mig convert DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR
Approved. In Claude Code, run:  /convert DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR

   Converter agent writes output/pyspark/DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR/: job, 6 tests, notes
$ python -m pytest -q output/pyspark/DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR
6 passed

$ python -m mig record-conversion DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR
converted (1 job file(s), 1 test file(s)).

   Reviewer agent writes review.json: 0 mismatches, 2 low-severity observations

$ python -m mig record-review DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR --as ashok
review signed off by ashok. Ready for parallel run.

$ python sample/run_sample.py
Input DM_ORDER.BOOKING_ITEM: 6 rows
Input ADS_DOMAIN.MEMBER_TIER_HIST: 5 rows
New (PySpark job): 5 rows -> sample/out/new
Old (hand-derived expected output): 5 rows -> sample/out/old

$ python -m mig reconcile DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR --old sample/out/old --new sample/out/new --keys BOOKING_ITEM_ID
CLEAN. Clean runs in a row: 1/10. Stage: in_parallel_run.

$ python -m mig history DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR
proposed   REPLACE  designer-agent (agent)  sha256:d71267023b07...
approved   REPLACE  loyalty.owner (owner)   sha256:d71267023b07...  Sample approval: gaps understood, case-insensitive join required
```

## What the sample proves

- The scanner finds the lineage, the Azkaban-to-shell-to-BTEQ chain, the hidden trigger of the copy job,
  the case-insensitive and fixed-length columns, and the personal data, from the source files alone.
- The coordinator refuses steps out of order, citations that do not exist, and approvals by the wrong person.
- The converted job reproduces Teradata's case-insensitive join: `tests/test_sample.py` shows that a
  naive translation is caught by reconciliation (one booking loses its tier).

## Still to do on a live system

1. Run `scripts/run_on_teradata_trial.py --setup` against the trial (credentials in environment variables).
2. Re-run `sample/run_sample.py`; it uses the real Teradata export automatically.
3. Re-scan with `--columns-csv sample/teradata_metadata/dbc_columns.csv` to confirm column facts from `DBC.ColumnsV`.
