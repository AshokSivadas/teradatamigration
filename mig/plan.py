"""mig plan: propose migration waves from the estate scan.

A proposal only: people decide the waves and pass them to `mig register --wave N`.

Rules
  - a table can only go in a wave after every table it reads from that is also being migrated,
    so the proposed wave is 1 + the highest wave among its migrated inputs (level order)
  - tables flagged not_scheduled (no job runs the code) are proposed as RETIRE candidates
  - no_consumer alone is only a note: marts are often read by BI tools outside the scanned code
  - views follow their base tables
  - a table that needs a human answer before it can be converted (dynamic SQL, unresolved mapping,
    cycle, several producers) is marked so the team can start its analysis early
"""
from __future__ import annotations

import csv
import json
from pathlib import Path

ATTENTION = {"dynamic_sql_in_producer", "mapping_unresolved", "cycle", "multiple_producers",
             "unparsed_in_producer", "columns_not_loaded"}
FIELDS = ["proposed_wave", "table", "level", "producer_type", "producer", "depends_on", "attention",
          "flags", "note"]


def propose(graph: dict, records_dir: Path) -> list[dict]:
    tables = graph["tables"]
    objects = graph["objects"]
    recs = {p.parent.name: json.loads(p.read_text(encoding="utf-8")) for p in records_dir.glob("*/scan.json")}
    retire = {t for t, r in recs.items() if "not_scheduled" in r["flags"]}
    migrate = set(recs) - retire

    wave: dict[str, int] = {}
    for t in sorted(migrate, key=lambda t: (recs[t]["level"], t)):
        inputs = [r.removeprefix("table:") for r in recs[t]["reads"] if r.startswith("table:")]
        deps = [i for i in inputs if i in migrate]
        wave[t] = 1 + max((wave.get(i, 0) for i in deps), default=0)

    rows = []
    for t, r in sorted(recs.items(), key=lambda x: (wave.get(x[0], 99), x[1]["level"], x[0])):
        inputs = [x.removeprefix("table:") for x in r["reads"] if x.startswith("table:")]
        deps = sorted(i for i in inputs if i in migrate)
        outside = sorted(i for i in inputs if i not in migrate)
        attention = sorted(ATTENTION & set(r["flags"]))
        if t in retire:
            proposed, note = "RETIRE?", "no job runs its code: confirm with usage (DBQL) before retiring"
        else:
            proposed = str(wave[t])
            note = ("reads tables not migrated (replicate during parallel run): " + ", ".join(outside)) if outside else ""
            if r["producer"]["type"] == "other" and objects.get(r["producer"]["id"], {}).get("kind") == "view":
                note = (note + "; " if note else "") + "view: recreate after its base tables"
            if "no_consumer" in r["flags"]:
                note = (note + "; " if note else "") + "no consumer in the code: check who reads it (BI, extracts) before migrating"
        rows.append({"proposed_wave": proposed, "table": t, "level": r["level"],
                     "producer_type": r["producer"]["type"], "producer": r["producer"]["id"],
                     "depends_on": ";".join(deps), "attention": ";".join(attention),
                     "flags": ";".join(r["flags"]), "note": note})
    return rows


def write(rows: list[dict], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(rows)
