---
description: Analyse one Teradata table and write its analysis.json (Designer agent)
argument-hint: <SCHEMA.TABLE>
---

Use the designer subagent to analyse the table $ARGUMENTS.

Its task file is `records/$ARGUMENTS/task_analyse.json`. If that file does not exist, stop and tell me to run
`python -m mig analyse $ARGUMENTS` first, because the coordinator has not allowed this step yet.
