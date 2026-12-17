---
name: override
description: Preview a person's change to a table's analysis (disposition, a producer's action or job, a column's mapping verdict or rule, a flag decision, gaps) and check it against every analysis rule, then hand the exact command to the person to record. Use for "/override <SCHEMA.TABLE> ..." or when an owner or engineer disagrees with an analysis. For wrong discovery facts use /correct instead.
argument-hint: "<SCHEMA.TABLE> <what to change, in plain words>"
---

# /override

The person states the change and the reason. You turn it into a `mig override` preview, show what
changes and whether the result passes every analysis check, and give them the command to record it.
Recording (`--apply`) is human-only: a hook blocks you from running it. You never edit `analysis.json`.

## Steps

1. Work out the table, the changes and the reason from the person's words:

   | They say | Change |
   |---|---|
   | "retire it" / "keep it on Teradata" | `disposition=RETIRE` / `disposition=KEEP` (and `approach=not_applicable`) |
   | "merge both procedures into one job called X" | `producer <ID> action=merge_into_job job=X` for each producer, and `approach=consolidated` |
   | "POINTS is wrong, it should be ..." | `column POINTS verdict=corrected rule="..." evidence=<citation>` (`producer=<ID>` if the table has several producers) |
   | "for incremental, do ... instead" | `flag incremental decision="..."` |
   | "gap 3 does not apply" / "also check ..." | `remove_gap 3` / `add_gap "..."` |

   If it is a wrong discovery fact (a read, PII, a loader), stop: that is `/correct`, then `/scan`.
   If the reason is missing, ask for it.

2. Preview (writes nothing): `python -m mig override <TABLE> <changes>`.
   If it prints `REFUSED`, show the message: either the change is unclear, or the changed analysis would
   fail a check (a corrected column needs a rule and evidence, every producer and flag must stay
   answered, citations must exist). Help the person fix the change and preview again.

3. Show the changes and say it passes every check. Then give them the command to run in their own
   terminal, exactly:
   `python -m mig override <TABLE> <changes> --as <their name> --reason "<their reason>" --apply`

4. Tell them what follows: the analysis is locked as human-made (the designer will not overwrite it),
   and the owner must approve this version (`/pending` shows it).
