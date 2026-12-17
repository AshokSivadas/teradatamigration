---
description: Convert one approved table to PySpark with tests (Converter agent)
argument-hint: <SCHEMA.TABLE>
---

First run `python -m mig convert $ARGUMENTS`. If it prints REFUSED, stop and show me the reason; do not convert.

If it is approved, use the converter subagent to convert the table $ARGUMENTS.

When the converter has finished, run `python -m mig record-conversion $ARGUMENTS`. End your answer with
the block it prints, word for word: `ACTION NEEDED - REVIEW` means an engineer must review and sign off
(run /review $ARGUMENTS, then the engineer runs record-review themselves).
