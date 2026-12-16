# overrides.yaml: what a person can correct, and what not

`/scan` only knows what is in the code. `overrides/overrides.yaml` is the one place a person writes facts
the code does not show. `/scan` reads it on every run; `register` never changes a record. Agents never
edit this file.

## What it can change

| Section | Fact you write | Example |
|---|---|---|
| `sources` | This table is a true source: nothing loads it | `REF.FX_RATE` comes from a reference team, no loader to find |
| `edges` | This loader, outside the scanned code, writes this table | the treasury team's feed writes `REF.FX_RATE` |
| `tables` → `add_reads` | This table also reads table X (the code hides it, e.g. dynamic SQL) | `DM_MART.MEMBER_360` reads `REF.COUNTRY` |
| `tables` → `remove_reads` | This table does not really read table X (dead code, a check query) | `DM_MART.MEMBER_360` does not use `DM_LOYALTY.POINTS_BALANCE` |
| `tables` → `add_pii` | This column is personal data | `DM_MART.MEMBER_360.FULL_NAME` |

Every entry under `edges` and `tables` needs `author` and `reason`. `/scan` refuses the whole file if
one is missing, or if a section or key is unknown.

```yaml
sources:
  - REF.FX_RATE

edges:
  - producer: treasury_fx_feed
    writes: REF.FX_RATE
    reads: [external:api:TREASURY_FX]
    author: data.architect
    reason: loaded by the treasury team's feed, outside these repos

tables:
  DM_MART.MEMBER_360:
    add_pii: [FULL_NAME]
    add_reads: [REF.COUNTRY]
    remove_reads: [DM_LOYALTY.POINTS_BALANCE]
    author: data.architect
    reason: name is personal data; country lookup is in dynamic SQL; balance read is dead code
```

## What it cannot change, and where that is fixed instead

| Field in `scan.json` | Why not here | Fix it with |
|---|---|---|
| `level`, `flags`, `upstream`, `consumers` | Computed from the graph | Correct the fact above; `/scan` recomputes them |
| `mapping` (column rules) | Read from the code | The designer corrects it in `analyse`, with evidence |
| `columns` (types, NOT CASESPECIFIC) | Read from the DDL | Add the DDL to the source repo, or `mig scan --columns-csv` (DBC.ColumnsV export) |
| `producer`, `statements`, `transformations` | The code itself | Fix the scanner if it read the code wrong, with a test |
| `schedule`, `runtime_edges` | Read from Azkaban jobs and scripts | Fix the job or script, or the scanner |

Overwriting a computed result would hide a scanner bug or a wrong fact instead of fixing it. Correcting
only facts keeps every table consistent, and each correction is kept with its author and reason.

## What happens after you change the file

1. Run `/scan` (or `python -m mig scan --as <you>`).
2. The graph changes: levels, flags, lineage and the records of every table downstream follow.
3. Each corrected table's `scan.json` lists the correction under `overrides_applied`.
4. A registered table whose record changed goes back to `discovered`: its analysis and approval must be
   done again. `/scan` prints `RE-APPROVAL NEEDED` for each one.
5. Run `register` for the tables you are working on.

A case the five keys above do not cover needs a new key, added to the scanner with a test. Do not
work around it by editing `scan.json`.
