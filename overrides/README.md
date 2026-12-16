# overrides.yaml: what a person can correct, and what not

`/scan` only knows what is in the code. `overrides/overrides.yaml` is the one place a person writes facts
the code does not show. `/scan` reads it on every run; `register` never changes a record.

## How to change it

Use the command, not an editor. It checks the correction, shows its impact before anything is written,
and records you as the author.

```bash
# preview: writes nothing, shows what would change (edges, levels, flags, records, re-approvals)
python -m mig correct DM_MART.MEMBER_360 add_pii FULL_NAME --reason "full name is personal data"
# record it
python -m mig correct DM_MART.MEMBER_360 add_pii FULL_NAME --reason "full name is personal data" --apply
python -m mig scan --as <you>
# then commit overrides/overrides.yaml on a branch and open a pull request (code owners review it)
```

In Claude Code, `/override` does the same from plain words ("FULL_NAME in MEMBER_360 is personal data")
and asks before it records anything. `python -m mig correct --list` shows every correction.

| Action | Means | Example |
|---|---|---|
| `add_pii COL ...` | these columns are personal data | `add_pii FULL_NAME` |
| `add_reads SCHEMA.T ...` | the table also reads T | `add_reads REF.COUNTRY` |
| `remove_reads SCHEMA.T ...` | the table does not really read T | `remove_reads DM_LOYALTY.POINTS_BALANCE` |
| `source` | nothing loads this table | `REF.FX_RATE source` |
| `loaded_by NAME [--reads X ...]` | a loader outside the code writes it | `REF.FX_RATE loaded_by treasury_fx_feed` |

The command refuses: an unknown action, a missing or one-word reason, a column not in the DDL, a table
with no record, `source` on a table the code loads, `remove_reads` of a read the scan did not find, and
a correction already recorded.

Who can change it: agents cannot edit the file (a Claude Code hook blocks it); `mig correct` is the only
route. On GitHub, `.github/CODEOWNERS` makes the owners review every change to `overrides/`, once branch
protection with "Require review from Code Owners" is turned on.

## What it can change

| Section | Fact you write | Example |
|---|---|---|
| `sources` | This table is a true source: nothing loads it | `REF.FX_RATE` comes from a reference team, no loader to find |
| `edges` | This loader, outside the scanned code, writes this table | the treasury team's feed writes `REF.FX_RATE` |
| `tables` → `add_reads` | This table also reads table X (the code hides it, e.g. dynamic SQL) | `DM_MART.MEMBER_360` reads `REF.COUNTRY` |
| `tables` → `remove_reads` | This table does not really read table X (dead code, a check query) | `DM_MART.MEMBER_360` does not use `DM_LOYALTY.POINTS_BALANCE` |
| `tables` → `add_pii` | This column is personal data | `DM_MART.MEMBER_360.FULL_NAME` |

Every entry needs `author` and `reason`. `/scan` refuses the whole file if
one is missing, or if a section or key is unknown.

```yaml
sources:
  - table: REF.FX_RATE
    author: data.architect
    reason: reference data from the treasury team, no loader to find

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
