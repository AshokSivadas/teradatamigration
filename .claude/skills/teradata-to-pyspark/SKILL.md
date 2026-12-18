---
name: teradata-to-pyspark
description: Rules for converting Teradata SQL, BTEQ and stored procedures to PySpark so results match exactly. Load before converting or reviewing any table.
---

# Teradata to PySpark: rules

Every rule here came from a real difference between Teradata and Spark results.
When a review or reconciliation finds a new kind of difference, add a numbered rule here,
with the table where it was found, so every later table gets it right the first time.

## Text
1. **Case-insensitive columns.** Columns with `casespecific: false` (Teradata's default in Teradata mode)
   compare regardless of case. In joins, filters and GROUP BY on these columns, compare `F.lower(col)`
   on both sides. Keep the original value in the output unless the analysis says otherwise.
2. **CHAR(n) padding.** Teradata pads CHAR values with spaces and ignores trailing spaces in comparisons.
   Apply `F.rtrim()` before comparing or joining on CHAR columns.
3. **Empty string vs NULL.** Teradata keeps `''` and NULL distinct; check every `COALESCE` and `NULLIF`.

## Dates and numbers
4. `CURRENT_DATE - 400` becomes `F.date_sub(F.current_date(), 400)`; for repeatable runs pass the run date as
   a parameter instead of using the current date.
5. `ADD_MONTHS` becomes `F.add_months`; check end-of-month behaviour in a test.
6. DECIMAL arithmetic: cast to the target precision and scale explicitly; do not rely on Spark's defaults.
7. Integer division in Teradata truncates; in Spark use `F.floor` or cast explicitly.

## Query constructs
8. `QUALIFY ROW_NUMBER() OVER (...) = 1` becomes a `Window` with `F.row_number()` and a filter. Make the
   ORDER BY fully deterministic (add tie-breaker columns) or results can differ between runs.
9. `MERGE INTO` becomes an upsert into the configured output table: the table format's MERGE if it has
   one, otherwise an explicit join-and-write. Set `WRITE_MODE = "merge"` and state which in the notes.
10. Volatile and global temporary tables become intermediate DataFrames; do not persist them.
11. `SEL` is `SELECT`; `ZEROIFNULL(x)` is `F.coalesce(x, F.lit(0))`; `NULLIFZERO(x)` is `F.when(x == 0, None).otherwise(x)`.

## BTEQ housekeeping (do not convert)
12. `.LOGON`, `.LOGOFF`, `.SET`, `.IF ERRORCODE`, `COLLECT STATISTICS`, `LOCKING ... FOR ACCESS`:
    these are housekeeping. Errors become job failures raised by Spark; statistics are not needed.

## Job structure
13. Each job module defines `TARGET`, `READS`, `OUTPUT_COLUMNS` and `WRITE_MODE` as literals, a pure
    `build(inputs, params)` that takes input DataFrames by table name and returns the output, and a
    `main()` that reads `READS`, calls `build` and writes `TARGET`. Tests call `build` with small DataFrames.
14. Table names, dates and paths come from `params`; the run date is a parameter, never `current_date()`.
    `params["run_date"]` is a `date`; every other procedure parameter keeps its name in lower case
    without the `P_` prefix (`P_BATCH_ID` is `params["batch_id"]`). With `WRITE_MODE = "append"`,
    `build` returns only the new rows; when the procedure reads its own target (NOT EXISTS), the
    target is in `inputs` under its table name. `mig run` runs "append" and "overwrite" jobs.
15. Personal data columns listed in `pii` must not be printed or logged.
16. Tests run on the engineer's machine or in CI with local Spark only:
    `SparkSession.builder.master("local[1]")`, in-memory DataFrames, no cluster, no Spark Connect, no
    database, no AWS. `record-conversion` refuses tests that do otherwise. The real job runs on the
    target runtime only in the parallel run.

## Added from reviews and reconciliation
<!-- Add new rules below as: N. Rule. (Found on: <TABLE>, <date>) -->
