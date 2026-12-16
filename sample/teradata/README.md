# Teradata and Informatica source estate

Source estate used by the migration accelerator (`teradatamigration`). Fictional airline booking and
loyalty systems. Run every job and script from this repo root.

## Lineage, by level

| Level | Table | Loaded by | File |
|---|---|---|---|
| 0 | PSS file `BOOKING_EXTRACT`, Oracle `LOYALTY.MEMBER_TIER`, `LOYALTY.MEMBER`, `LOYALTY.POINTS_TXN` | external sources | |
| 0 | `REF.FX_RATE` | no loader in this repo | |
| 1 | `LANDING.BOOKING_ITEM_RAW`, `LANDING.BOOKING_CANCEL_RAW`, `LANDING.MEMBER_TIER_RAW` | Informatica `wf_LND_BOOKING_DAILY` | `informatica/wf_LND_BOOKING_DAILY.xml` |
| 1 | `LANDING.MEMBER_RAW`, `LANDING.POINTS_TXN_RAW` | Informatica `wf_LND_LOYALTY_DAILY` | `informatica/wf_LND_LOYALTY_DAILY.xml` |
| 2 | `DM_ORDER.BOOKING_ITEM` (+ `ETL_CTRL.DQ_REJECT`) | `DM_ORDER.SP_LOAD_BOOKING_ITEM` | `procedures/` |
| 2 | `ADS_DOMAIN.MEMBER_TIER_HIST` | `ADS_DOMAIN.SP_LOAD_MEMBER_TIER_HIST` | `procedures/` |
| 2 | `ADS_DOMAIN.MEMBER` (type-2 history) | `ADS_DOMAIN.SP_LOAD_MEMBER` | `procedures/` |
| 3 | `DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR` | BTEQ | `bteq/booking_item_member_attr.bteq` |
| 3 | `DM_LOYALTY.POINTS_LEDGER` | **two producers**: `SP_LOAD_POINTS_LEDGER` (partner, redemptions) and `SP_ACCRUE_FLIGHT_POINTS` (flights) | `procedures/` |
| 3 | `DM_ARCHIVE.BOOKING_ITEM_2019` | legacy BTEQ, **no job runs it** | `bteq/legacy/archive_booking_2019.bteq` |
| 4 | `DM_LOYALTY.POINTS_BALANCE` | `SP_LOAD_POINTS_LEDGER` (same procedure as the ledger) | `procedures/` |
| 4 | `DM_MART.ROUTE_REVENUE_DAILY` | BTEQ | `bteq/route_revenue_daily.bteq` |
| 5 | `DM_MART.MEMBER_360` | `DM_MART.SP_BUILD_MEMBER_360` | `procedures/` |
| 6 | `DM_MART.MEMBER_SEGMENT` | BTEQ, then BI extract DAG | `bteq/member_segment.bteq` |
| 7 | `DM_MART.V_MEMBER_360_ACTIVE` | view | `ddl/loyalty_and_mart_tables.sql` |
| — | `ETL_CTRL.JOB_RUN_LOG` | every procedure (control table) | |

## Azkaban flow

```
infa_wf_lnd_booking_daily ─┬─ sp_load_booking_item ──── check_booking_item ─────┬─ booking_item_member_attr ─┬─ route_revenue_daily
                           └─ sp_load_member_tier_hist ─ check_member_tier_hist ─┤                            │
                                                                                 └─ sp_accrue_flight_points ──┤
infa_wf_lnd_loyalty_daily ── sp_load_member ── sp_load_points_ledger ────────────────────────────────────────┴─ sp_build_member_360 ── member_segment
```

## How jobs run code

| Pattern | Example |
|---|---|
| Script names the BTEQ file | `run_booking_item_member_attr.sh`: `bteq < bteq/booking_item_member_attr.bteq` |
| Shared script, file passed by the job | `sp_load_member.job`: `sh scripts/run_bteq.sh bteq/call_sp_load_member.bteq` |
| Shared script, file built from an argument | `member_segment.job`: `sh scripts/run_mart_script.sh member_segment` → `bteq/${NAME}.bteq`, then DAG `dag_bi_extract_${NAME}` |
| BTEQ calls a procedure | `bteq/call_sp_*.bteq`: `CALL SCHEMA.SP_...` |
| Informatica | `run_infa_workflow.sh LANDING wf_...`: `pmcmd startworkflow` |

## What the code exercises

Volatile tables with `QUALIFY` dedup, `MERGE` (with a `USING` subquery), Teradata `UPDATE ... FROM`,
`INSERT ... WITH` (CTE), cursor `FOR` loops, dynamic SQL (`DBC.SysExecSQL`), `NOT EXISTS` incremental
loads, type-2 history, aggregates, `CASE` rules, Informatica filters, routers, expressions and SQL
overrides, a view, and an unscheduled legacy script.

## Folders

| Folder | Contents |
|---|---|
| `ddl/` | Table and view DDL |
| `informatica/` | PowerCenter workflow exports (XML) |
| `procedures/` | Stored procedures, one file each |
| `bteq/` | BTEQ scripts; `call_*.bteq` only call a procedure; `legacy/` is not scheduled |
| `azkaban/` | Azkaban `.job` files |
| `scripts/` | Shell scripts the jobs run |
| `seed/` | Seed rows for the original sample run |
