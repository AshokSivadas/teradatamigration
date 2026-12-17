---
description: Independently review a converted table against the original Teradata logic (Reviewer agent)
argument-hint: <SCHEMA.TABLE>
---

Use the reviewer subagent to review the conversion of $ARGUMENTS and write its review.json.
Then summarise the mismatches for me, if any, by severity.

Do not sign off yourself: `python -m mig record-review $ARGUMENTS --as <engineer>` is run by the engineer
after reading the review. If there are mismatches, say they must be fixed (/convert again) before
sign-off. End with: "ACTION NEEDED - REVIEW: an engineer must read output/pyspark/$ARGUMENTS/review.json
and sign off with python -m mig record-review $ARGUMENTS --as <you>."
