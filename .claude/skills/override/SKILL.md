---
name: override
description: Record a person's correction to discovery (a table is a true source, a loader outside the code, a read to add or remove, a PII column) in overrides/overrides.yaml, with its impact shown first. Use for "/override ..." or when someone says the scan got a table's lineage or PII wrong.
argument-hint: "<SCHEMA.TABLE> <add_pii|add_reads|remove_reads|source|loaded_by> [values] \"<reason>\""
---

# /override

The person states the fact and the reason. You only turn it into a `mig correct` command, show its
impact, and write it when they say yes. You never decide a correction yourself, never invent a reason,
and never edit `overrides/overrides.yaml` directly (a hook blocks it).

## Steps

1. Work out from the person's words: the table, the action, the values, the reason.

   | They say | Action | Values |
   |---|---|---|
   | "column X is personal data" | `add_pii` | X |
   | "it also reads T" (hidden in dynamic SQL, another script) | `add_reads` | T |
   | "it does not really read T" | `remove_reads` | T |
   | "nothing loads it; it is a source" | `source` | none |
   | "team/feed N loads it" | `loaded_by` | N (and `--reads` if they say what N reads) |

   If the table or the reason is missing, ask. If they want to change a level, a flag, a column mapping
   or a column type, do not run anything: say where that is fixed, from `overrides/README.md`.

2. Preview (writes nothing):
   `python -m mig correct <TABLE> <action> [values] --reason "<their reason>"`
   If it prints `REFUSED`, show the message and stop.

3. Show the person, briefly: the correction, any notes, and the impact (edges added or removed,
   level and flag changes, records that change, and every `RE-APPROVAL NEEDED` line word for word).
   Ask: record it?

4. Only after a clear yes, run the same command with `--apply`, then `python -m mig scan --as <user>`,
   and report the scan's changes and any `RE-APPROVAL NEEDED`.

5. Tell them the change is not reviewed yet: commit `overrides/overrides.yaml` on a branch and open a
   pull request (code owners review it). Then `/register` the affected tables they are working on.

## Closing block

The `mig` command prints an `ACTION NEEDED` block (a person must decide or check) or a `NEXT STEP`
block (no human decision). End your answer with that block, word for word, as the last thing the person
reads. If it says ACTION NEEDED, also say so in your first line. Never take the action a person must take.
