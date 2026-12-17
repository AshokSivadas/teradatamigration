---
name: register
description: Register one or more scanned tables into the migration workflow (stage 'discovered'), optionally in a wave. Use for "/register <SCHEMA.TABLE> [...] [--wave N]", or when asked to register, add or enrol tables for migration.
argument-hint: "<SCHEMA.TABLE> [<SCHEMA.TABLE> ...] [--wave N]"
---

# /register

`register` is a gate run by the coordinator, not by you. You run the command and report what it says.
You never edit `scan.json`, `discovery.json`, `overrides/overrides.yaml` or `state.db`.

## Steps

1. If no table was given, stop and ask which tables. Do not register everything.

2. From the repository root run:
   `python -m mig register <TABLE> [<TABLE> ...] [--wave N]`

3. Report each table's result, word for word:
   - `registered at stage 'discovered'`: done.
   - `unchanged since last registration`: nothing to do.
   - `(changed: earlier analysis and approval no longer apply)`: say plainly that this table must be
     analysed and approved again.
   - `flags for analyse to address: ...`: list them; the next step must answer each one.

4. If it prints `REFUSED`, show the message, then say where it is fixed (never by editing `scan.json`):

   | Message | Fix |
   |---|---|
   | `scan.json not found: run /scan first` | Run `/scan` |
   | `... or the table has no producer` | Not a table to migrate as code; check its flags in `estate/tables.csv` (source, control table) |
   | `discovery record invalid: <field>` with a shape problem (missing field, unknown value) | Scanner bug: report it to an engineer |
   | `discovery record invalid` caused by a wrong fact (a read, PII) | A person corrects it in `overrides/overrides.yaml` (see `overrides/README.md`), then `/scan` |

5. End with `python -m mig status` for the registered tables, and the next step:
   `python -m mig analyse <TABLE>`, then `/analyse <TABLE>`.

## Closing block

The `mig` command prints an `ACTION NEEDED` block (a person must decide or check) or a `NEXT STEP`
block (no human decision). End your answer with that block, word for word, as the last thing the person
reads. If it says ACTION NEEDED, also say so in your first line. Never take the action a person must take.
