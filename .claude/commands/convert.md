---
description: Convert one approved table to PySpark with tests (Converter agent)
argument-hint: <SCHEMA.TABLE>
---

First run `python -m mig convert $ARGUMENTS`. If it prints REFUSED, stop and show me the reason; do not convert.

If it is approved, use the converter subagent to convert the table $ARGUMENTS.
