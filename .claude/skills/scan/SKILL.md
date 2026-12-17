---
name: scan
description: Scan the whole Teradata estate (every repo in config.yaml) and explain the lineage, levels, flags and what changed. Use for "/scan" or "/scan <SCHEMA.TABLE>", or when asked to rescan, find a table's producer, or show the hierarchy.
argument-hint: "[SCHEMA.TABLE]"
---

# /scan

The scanner is deterministic Python. You run it and explain its output. You never parse the source
files yourself to produce lineage, and you never edit what it writes.

## Steps

1. From the repository root run:
   - `/scan` → `python -m mig scan --as <your user name>`
   - `/scan SCHEMA.TABLE` → `python -m mig scan --as <user> --table SCHEMA.TABLE`
   If it prints `REFUSED`, show the message and stop.

2. Report, in this order and briefly:
   - repos and commits scanned; counts of files, tables, records, unparsed statements
   - tables per level (L0 = sources)
   - flagged tables, grouped by flag
   - changes since the previous scan (from the output or `estate/scan_diff.json`)
   - every `RE-APPROVAL NEEDED` line, word for word: those tables went back to `discovered`
   - for `/scan TABLE`: its producer, chain (job → script → code), upstream tree, and a summary of
     `records/TABLE/mapping.csv`: how many columns are direct, derived, system, unresolved, not loaded,
     plus the table-level joins and filters, and where its columns come from (origin kinds in
     `records/TABLE/column_lineage.csv`)

3. Only for flags that need judgement, read the cited files and suggest a likely cause.
   Write suggestions in your answer only:

   | Flag | What to check |
   |---|---|
   | `no_producer_found` | Is it a real source (reference data, a feed)? Or is the loader in a repo not in `config.yaml`, or in dynamic SQL? |
   | `unparsed_in_producer` | Which statement, and why sqlglot could not read it |
   | `dynamic_sql_in_producer` | What table names the dynamic SQL can touch |
   | `multiple_producers` | Are the writers separate loads or one load split across code? |
   | `cycle` | Which statements make the loop |
   | `not_scheduled` | Is the code dead, or run by a scheduler that is not scanned? |
   | `no_consumer` | Candidate to retire; confirm with usage data |
   | `mapping_unresolved` | Which columns, and what the code does there (SELECT *, unknown column) |
   | `columns_not_loaded` | Are those columns filled elsewhere, defaulted, or unused? |

4. Never change `overrides/overrides.yaml`, `config.yaml`, `estate/` or `records/` yourself. A person adds a
   confirmed source (`sources:`), a producer outside the code (`edges:`) or one table's facts (`tables:`
   with `add_reads`, `remove_reads`, `add_pii`), each with `author` and `reason`, to
   `overrides/overrides.yaml` and runs `/scan` again. If `/scan` refuses that file, show the message.
   When someone asks to correct something else (a level, a mapping, a column type), say where it is
   fixed instead, using the table in `overrides/README.md`.

## Outputs

| File | Contents |
|---|---|
| `estate/inventory.csv` | Every file found, its kind, objects, statements, unparsed |
| `estate/tables.csv` | Every table: level, producers, consumer count, flags |
| `estate/graph.json` | Objects, edges (writes, reads, calls, depends_on, triggers, replicated_by), tables |
| `estate/scan_diff.json` | Changes since the previous scan |
| `records/<TABLE>/scan.json` | Discovery record for each produced table (input to `mig register`), including its column mapping |
| `records/<TABLE>/mapping.csv` | Column mapping for one table: target column, kind, sources, rule, steps, context, lines |
| `estate/mapping.csv` | The same for every table |
| `records/<TABLE>/column_lineage.csv` | Each column traced across tables to its origin: origin, origin kind, hops, transformed, path |
| `estate/column_lineage.csv` | The same for every table |

## Closing block

The `mig` command prints an `ACTION NEEDED` block (a person must decide or check) or a `NEXT STEP`
block (no human decision). End your answer with that block, word for word, as the last thing the person
reads. If it says ACTION NEEDED, also say so in your first line. Never take the action a person must take.
