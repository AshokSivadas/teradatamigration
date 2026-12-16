# Teradata and Informatica source estate

Source estate used by the migration accelerator (teradata-migration-new). Run every job and script from this repo root. All systems and data are fictional.

## Lineage, end to end

| Step | Object | File | Reads | Writes |
|---|---|---|---|---|
| 1 | Informatica workflow `wf_LND_BOOKING_DAILY`, mapping `m_LND_BOOKING_ITEM` | `informatica/wf_LND_BOOKING_DAILY.xml` | PSS flat file `BOOKING_EXTRACT` | `LANDING.BOOKING_ITEM_RAW`, `LANDING.BOOKING_CANCEL_RAW` |
| 1 | same workflow, mapping `m_LND_MEMBER_TIER` | same file | Oracle `LOYALTY.MEMBER_TIER` | `LANDING.MEMBER_TIER_RAW` |
| 2 | Procedure `DM_ORDER.SP_LOAD_BOOKING_ITEM` | `procedures/DM_ORDER.SP_LOAD_BOOKING_ITEM.sql` | `LANDING.BOOKING_ITEM_RAW`, `LANDING.BOOKING_CANCEL_RAW`, `REF.FX_RATE` | `DM_ORDER.BOOKING_ITEM`, `ETL_CTRL.DQ_REJECT`, `ETL_CTRL.JOB_RUN_LOG` |
| 2 | Procedure `ADS_DOMAIN.SP_LOAD_MEMBER_TIER_HIST` | `procedures/ADS_DOMAIN.SP_LOAD_MEMBER_TIER_HIST.sql` | `LANDING.MEMBER_TIER_RAW` | `ADS_DOMAIN.MEMBER_TIER_HIST`, `ETL_CTRL.JOB_RUN_LOG` |
| 3 | BTEQ script | `bteq/booking_item_member_attr.bteq` | `DM_ORDER.BOOKING_ITEM`, `ADS_DOMAIN.MEMBER_TIER_HIST` | `DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR` |
| 4 | Lakehouse copy | `scripts/run_booking_item_member_attr.sh` | `DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR` | DAG `dag_replicate_td_booking_item_member_attr` |

## Azkaban flow

```
infa_wf_lnd_booking_daily
 ├── sp_load_booking_item ──── check_booking_item ─────┐
 └── sp_load_member_tier_hist ─ check_member_tier_hist ┴── booking_item_member_attr
```

## What the big procedure exercises

`DM_ORDER.SP_LOAD_BOOKING_ITEM` contains the constructs a real conversion has to handle:

- IN/OUT parameters, an EXIT HANDLER that logs failures, `LEAVE` for early exit
- volatile tables with `QUALIFY ROW_NUMBER()` dedup
- data-quality rules that write rejects and then delete them
- FX conversion with the latest rate on or before the run date, and `CAST(... AS DECIMAL(12,2))` rounding
- `MERGE` (update plus insert)
- a cursor `FOR` loop deleting rows one at a time (set-based in PySpark)
- dynamic SQL through `DBC.SysExecSQL` (housekeeping, statistics)
- `ACTIVITY_COUNT` for row counts and a reject-rate threshold that sets WARNING
- NOT CASESPECIFIC comparisons on character keys

## Folders

| Folder | Contents |
|---|---|
| `ddl/` | Table DDL: `booking_tables.sql` (DM, ADS), `landing_and_control.sql` (LANDING, REF, ETL_CTRL) |
| `informatica/` | PowerCenter workflow export (XML) |
| `procedures/` | Stored procedures, one file per procedure |
| `bteq/` | BTEQ scripts; `call_*.bteq` only call a procedure |
| `azkaban/` | Azkaban `.job` files |
| `scripts/` | Shell scripts the jobs run |
| `seed/` | Seed rows for the sample run |

## Scanner coverage today

`mig.scan` (in teradata-migration-new) reads `ddl/`, `bteq/`, `azkaban/` and `scripts/`. It does not yet parse `procedures/` or `informatica/`.
