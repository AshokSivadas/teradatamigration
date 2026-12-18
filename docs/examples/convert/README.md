# Example: the files of the /convert step

**Test output, not a real conversion.** These files come from the test table
`DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR` (the fixture in `tests/fixtures/records/`), run through the flow in a
scratch folder. The test script stood in for the owner (approval) and for the converter agent. No real
table was approved or converted to make them.

| File | Written by | What it is |
| --- | --- | --- |
| `task_convert.json` | `python -m mig convert <TABLE>` (Python) | The work order for the converter agent, built from the approved analysis and the discovery record |
| `coverage.json` | the converter agent | One line per item in `items_to_cover`: the test that proves the code handles it |

For a real table they are at `records/<TABLE>/task_convert.json` and `output/pyspark/<TABLE>/coverage.json`.

## task_convert.json

| Field | Meaning |
| --- | --- |
| `analysis_hash` | The approved analysis this task is built from; `mig convert` refuses if the approval is of another version |
| `approach` | `like_for_like` (one job per producer) or `consolidated` |
| `jobs` | Each job's name, the files to write, and the producers it replaces |
| `target_columns` | Every column with its type and whether it is NOT CASESPECIFIC |
| `pii` | Columns never to print or log |
| `allowed_reads` | The only tables the job may read |
| `table_context` | Joins and filters of the Teradata code that the job must carry over |
| `items_to_cover` | Every gap and flag decision of the analysis that the code must handle |
| `write_to`, `coverage_file`, `notes_file` | Where the converter writes |
| `human_edited` | A person changed the output by hand (`.human_edited` exists): the converter does not overwrite files and writes `proposed_changes.md` instead |

## coverage.json

`record-conversion` refuses the conversion if an item of `items_to_cover` is missing here, or names a
test that does not exist. The test version has one item; `DM_LOYALTY.POINTS_LEDGER` will have 18 (16 gaps and 2 flag decisions).
