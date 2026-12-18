# Showcase: DM_LOYALTY.POINTS_LEDGER

Input data and the expected Teradata output for showing the accelerator end to end without a Teradata
system.

> **The expected output is hand-checked, not a Teradata run.** It is our reading of the two procedures
> with the Teradata rules made explicit (`reference_model.py`), and every row is derived below. When a
> Teradata system is available, load `teradata_seed.sql`, run the procedures (see the end) and use
> `mig export` instead: nothing else in the flow changes.

## Files

| File | What |
| --- | --- |
| `RUNBOOK.md` | Every command of the showcase, in order, from a fresh clone |
| `inputs/*.csv` | The four input tables, one row per line, as Teradata would hold them |
| `inputs/runs.csv` | The four run dates and the partner batch loaded on each |
| `expected/points_ledger_after_<date>.csv` | The ledger after both jobs ran on that date (cumulative) |
| `reference_model.py` | Writes the expected files and `teradata_seed.sql` from the inputs |
| `teradata_seed.sql` | The same input rows as Teradata INSERTs |

`LOAD_TS` is empty in the expected files: Teradata sets it from the clock, so the validation file
ignores it.

## The runs

Both Azkaban jobs run once per run date: `sp_accrue_flight_points` (flights of the day before) and
`sp_load_points_ledger` (one partner batch). The ledger is never truncated.

| Run date | Flights picked | Partner batch | Rows added | Ledger rows |
| --- | --- | --- | --- | --- |
| 2026-12-16 | 2026-12-15 | 101 | 4 FLT + 3 PTX | 7 |
| 2026-12-17 | 2026-12-16 | 102 | 3 FLT + 2 PTX | 12 |
| 2026-12-18 | 2026-12-17 | 103 | 2 FLT + 2 PTX | 16 |
| 2026-12-19 | 2026-12-18 | 104 | 1 FLT + **0 PTX** | 17 |

Run dates 1 to 3 are the clean parallel run. Run date 4 is the trap: one partner row has no `TXN_TS`.

## Teradata rules used

| Rule | Teradata behaviour | Where in the code |
| --- | --- | --- |
| R1 | NOT CASESPECIFIC columns compare, join, group and partition regardless of case | MEMBER_ID joins and PARTITION BY, `CASE TRIM(TIER_CODE)`, `IS_CURRENT = 'Y'`, the LEDGER_ID NOT EXISTS |
| R2 | CHAR(n) is padded with spaces; trailing spaces do not count in comparisons | `TIER_CODE CHAR(10)` |
| R3 | `CAST(DECIMAL AS INTEGER)` truncates the fraction | accrual, lines 22-27 |
| R4 | NULL in arithmetic gives NULL | accrual, `FARE_AMOUNT` NULL |
| R5 | NOT EXISTS sees the ledger as it was before the INSERT started | both procedures |
| R6 | A NOT NULL violation fails the whole INSERT; the EXIT HANDLER logs FAILED and returns -1, nothing is raised | partner load, lines 73-83 and `TXN_DATE NOT NULL` |

## Every row, derived

Flight accruals (`SP_ACCRUE_FLIGHT_POINTS`): `POINTS = CAST(FARE_AMOUNT x multiplier AS INTEGER)`,
multiplier from the member's tier on the **run date** (`EFFECTIVE_DT <= P_RUN_DATE`), latest
`EFFECTIVE_DT`, then latest `LOAD_TS`; PLATINUM 3.0, GOLD 2.0, SILVER 1.5, anything else or no tier 1.0.

| Run | Booking | Member | Tier used, and why | Fare x multiplier | POINTS |
| --- | --- | --- | --- | --- | --- |
| 12-16 | BI1001 | M1001 | GOLD (2026-06-01). The 2025 SILVER row is keyed `m1001`: same member by R1, but older | 420.00 x 2.0 = 840.00 | 840 |
| 12-16 | BI1002 | m1002 | `gold` matches `WHEN 'GOLD'` by R1; booking `m1002` joins tier `M1002` by R1 | 380.50 x 2.0 = 761.00 | 761 |
| 12-16 | BI1003 | NULL | not loaded: `MEMBER_ID IS NOT NULL` | | |
| 12-16 | BI1004 | M1005 | no tier row: ELSE 1.0 | 250.75 x 1.0 = 250.75 | 250 (R3) |
| 12-16 | BI1005 | M1004 | BLUE and SILVER both effective 2026-03-01; SILVER has the later LOAD_TS | 333.33 x 1.5 = 499.995 | **499** (R3; rounding would give 500) |
| 12-17 | BI1006 | M1003 | PLATINUM effective 2026-12-17 = the run date, so it applies to the 12-16 flight | 300.00 x 3.0 = 900.00 | 900 |
| 12-17 | BI1007 | M1001 | GOLD | NULL x 2.0 | **NULL** (R4) |
| 12-17 | BI1008 | M1006 | `GOLD      ` (padded) matches by R2. M1006 is not in ADS_DOMAIN.MEMBER: the accrual does not check | 199.99 x 2.0 = 399.98 | 399 (R3) |
| 12-18 | BI1009 | M1002 | `gold` (R1) | 1000.00 x 2.0 = 2000.00 | 2000 |
| 12-18 | BI1010 | m1004 | SILVER (R1 join, LOAD_TS tie-break) | 100.10 x 1.5 = 150.15 | 150 (R3) |
| 12-19 | BI1012 | M1001 | GOLD | 50.00 x 2.0 = 100.00 | 100 |
| never | BI1011 | M1001 | flight 2026-12-14: no run date picks it | | |

Partner rows (`SP_LOAD_POINTS_LEDGER`): only the batch of the run, `POINTS` not NULL, member with a
current row in ADS_DOMAIN.MEMBER; `TXN_TYPE` upper-cased; BURN stored negative, anything else positive
(`ABS`); `SOURCE_SYSTEM` = `PARTNER_CODE`, or `LOYALTY` when NULL; `TXN_DATE` = date of `TXN_TS`.

| Batch | Txn | Result |
| --- | --- | --- |
| 101 | TX5001 | EARN 500, HOTELX, 2026-12-15 |
| 101 | TX5002 | `burn` becomes BURN, -300; NULL partner gives LOYALTY; 23:59:59 stays 2026-12-15; member `m1002` matches `M1002` (R1) |
| 101 | TX5003 | not loaded: M1005 has no current row |
| 101 | TX5004 | not loaded: M1006 is not in ADS_DOMAIN.MEMBER |
| 101 | TX5005 | not loaded: POINTS is NULL |
| 101 | TX5006 | `Earn` -40 becomes EARN **+40** (`ABS`); M1003's `IS_CURRENT = 'y'` matches `'Y'` (R1) |
| 102 | TX5007 | EARN 250, CARX: M1004's second row is the current one |
| 102 | tx5001 | not loaded: `PTX-tx5001` equals the existing `PTX-TX5001` by R1, so NOT EXISTS is false |
| 102 | TX5008 | BURN -1000, AIRSHOP (R1 on `IS_CURRENT = 'y'`) |
| 103 | TX5009 | EARN 75, HOTELX |
| 103 | TX5010 | BURN -200, AIRSHOP |
| 104 | TX5011, TX5012 | **neither loaded**: TX5012 has no TXN_TS, so `TXN_DATE` would be NULL, the whole INSERT fails, and the EXIT HANDLER swallows it (R6). TX5011 is lost with it |

## What the showcase demonstrates

- Run dates 12-16 to 12-18: a correct conversion reconciles clean, segment by segment (FLT, PTX),
  with case, padding, truncation and NULLs all matching.
- A planted bug (a case-sensitive MEMBER_ID join) is caught: BI1002 and BI1010 lose their tier,
  POINTS differ, the table goes back to `in_parallel_run`, and MEMBER_ID is shown only as a hash.
- Run date 12-19: Teradata silently loads no partner rows. A PySpark job that loads TX5011, or fails
  loudly, differs from Teradata. That difference is a business decision (analysis gaps 7 and 8), not
  a bug to hide, and the showcase shows the owner taking it.

Not in the data, on purpose: two tier rows with the same EFFECTIVE_DT and LOAD_TS (Teradata's pick is
not defined, gap 11), and a member with two current rows (the partner join would duplicate rows,
gap 12).

## With a real Teradata later

1. Create the tables from `teradata-informatica-repo/ddl/`, the two procedures from `procedures/`,
   then load `teradata_seed.sql`.
2. For each line of `inputs/runs.csv`:
   `CALL DM_LOYALTY.SP_ACCRUE_FLIGHT_POINTS(DATE '<run date>', rc);`
   `CALL DM_LOYALTY.SP_LOAD_POINTS_LEDGER(<batch>, DATE '<run date>', rc);`
   then `python -m mig export DM_LOYALTY.POINTS_LEDGER --run-date <run date>`.
3. If Teradata's ledger differs from `expected/`, Teradata is right: correct the reading here.
