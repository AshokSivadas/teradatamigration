# Conversion notes: DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR

Source: `sample/teradata/bteq/booking_item_member_attr.bteq` at commit 94243fe, lines 10-42.
Approach: like-for-like (one BTEQ script to one PySpark job).

| Teradata (line) | PySpark | Rule |
| --- | --- | --- |
| `DELETE ... ALL` (10) then `INSERT ... SELECT` (13-42) | `build()` returns the full result; `main()` writes with `mode("overwrite")` | Full refresh |
| `QUALIFY ROW_NUMBER() OVER (PARTITION BY MEMBER_ID ORDER BY EFFECTIVE_DT DESC, LOAD_TS DESC) = 1` (36-38) | `Window` + `row_number()` + filter; partition key `lower(rtrim(MEMBER_ID))` | 8, 1 |
| `LEFT JOIN ... ON b.MEMBER_ID = t.MEMBER_ID` (34-40), NOT CASESPECIFIC | Join on `lower(rtrim(MEMBER_ID))` on both sides | 1 |
| `TRIM(b.ORIGIN) \|\| '-' \|\| TRIM(b.DESTINATION)` (28) | `concat(trim, '-', trim)`; NULL if either part is NULL, as in Teradata | |
| `CURRENT_DATE` (31, 42) | `run_date` parameter | 4 |
| `CURRENT_DATE - 400` (42) | `date_sub(run_date, 400)` | 4 |
| CHAR(6) `PNR`, CHAR(1) `CABIN`, CHAR(10) `TIER_CODE` | Trailing spaces trimmed in the output | 2 |
| `.LOGON`, `.SET`, `.IF ERRORCODE`, `COLLECT STATISTICS`, `.LOGOFF` | Not converted (housekeeping); Spark raises on error | 12 |

## Decisions to confirm

- **CHAR columns are written without trailing spaces.** Downstream readers of the Iceberg table get `GOLD`, not `GOLD      `. Reconciliation ignores trailing spaces.
- **Tie on EFFECTIVE_DT and LOAD_TS.** If both are equal for one member, Teradata and Spark may each pick a different row. The sample data has no such case; confirm with the data owner that it cannot happen, or add a tie-breaker in both systems.
