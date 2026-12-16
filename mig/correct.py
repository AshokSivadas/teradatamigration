"""mig correct: the only way to change overrides/overrides.yaml.

  mig correct TABLE add_pii COL [COL ...]      --reason "..."
  mig correct TABLE add_reads SCHEMA.T [...]   --reason "..."
  mig correct TABLE remove_reads SCHEMA.T [...] --reason "..."
  mig correct TABLE source                     --reason "..."   (TABLE is a true source)
  mig correct TABLE loaded_by NAME [--reads X ...] --reason "..."  (a loader outside the code)
  mig correct --list

Without --apply it changes nothing: it checks the correction and shows its impact (a scan with the
correction, compared with the last scan). With --apply it writes the entry; run `mig scan` after.
The author is --as, else the git user name. Every correction needs a reason.
"""
from __future__ import annotations

import copy
import getpass
import json
import subprocess
from pathlib import Path

import yaml

from .scanner.estate import OVERRIDE_KEYS, OverrideError, check_overrides, run

ACTIONS = ("add_pii", "add_reads", "remove_reads", "source", "loaded_by")

HEADER = """\
# Corrections to what /scan reads from the code. The only file people change for discovery.
# Change it with `python -m mig correct` (or /override in Claude Code), not by hand:
# the command checks the entry, shows its impact and records the author.
# /scan reads this file on every run; register never changes a record. Agents never edit it directly.
# What this file can and cannot change: overrides/README.md
"""


class CorrectionError(ValueError):
    pass


def author(explicit: str | None) -> str:
    if explicit:
        return explicit
    out = subprocess.run(["git", "config", "user.name"], capture_output=True, text=True)
    return out.stdout.strip() or getpass.getuser()


def load(path: Path) -> dict:
    data = (yaml.safe_load(path.read_text(encoding="utf-8")) or {}) if path.exists() else {}
    for k in OVERRIDE_KEYS:
        data.setdefault(k, [] if k != "tables" else {})
    data["tables"] = data["tables"] or {}
    return data


def save(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    body = yaml.safe_dump({k: data.get(k) or ([] if k != "tables" else {}) for k in ("sources", "edges", "tables")},
                          sort_keys=False, allow_unicode=True, width=110)
    path.write_text(HEADER + "\n" + body, encoding="utf-8")


def apply_change(data: dict, table: str, action: str, values: list[str], reason: str, who: str,
                 reads: list[str] | None, estate: dict) -> tuple[dict, list[str]]:
    """Return (new data, notes). Raises CorrectionError for anything that cannot be accepted."""
    if action not in ACTIONS:
        raise CorrectionError(f"'{action}' is not a correction. Allowed: {', '.join(ACTIONS)}. "
                              "Levels, flags, mappings and column types are not corrected here: see overrides/README.md")
    if not reason or len(reason.strip()) < 10:
        raise CorrectionError("a reason of at least a few words is required (--reason \"...\")")
    if "." not in table:
        raise CorrectionError(f"'{table}' is not SCHEMA.TABLE")
    table = table.upper()
    tables = estate.get("tables", {})
    known = f"table:{table}" in tables
    info = tables.get(f"table:{table}", {})
    new, notes = copy.deepcopy(data), []

    if action in ("add_pii", "add_reads", "remove_reads"):
        if not values:
            raise CorrectionError(f"{action} needs at least one value")
        if not known or not info.get("producers"):
            raise CorrectionError(f"{table} has no producer in the last scan: only produced tables have a record "
                                  "to correct (run `mig scan` first if it is new)")
        values = [v.upper() for v in values]
        if action == "add_pii":
            rec_file = Path("records") / table / "scan.json"
            cols = json.loads(rec_file.read_text(encoding="utf-8")).get("columns", {}) if rec_file.exists() else {}
            missing = [v for v in values if cols and v not in cols]
            if missing:
                raise CorrectionError(f"{table} has no column {', '.join(missing)} in its DDL")
        if action == "add_reads":
            for v in values:
                if f"table:{v}" not in tables:
                    notes.append(f"{v} is not seen anywhere in the scanned code; it will appear as a table with no producer")
        if action == "remove_reads":
            prods = set(info.get("producers", []))
            for v in values:
                readers = set(tables.get(f"table:{v}", {}).get("consumers", []))
                if not readers & prods:
                    raise CorrectionError(f"{table}'s producer does not read {v} in the last scan: nothing to remove")
        entry = new["tables"].setdefault(table, {})
        if entry.get("author") and entry["author"] != who:
            notes.append(f"{table} already has corrections by {entry['author']}; the entry's author becomes {who}")
        current = entry.get(action, [])
        added = [v for v in values if v not in current]
        if not added:
            raise CorrectionError(f"already recorded: {table} {action} {', '.join(values)}")
        entry[action] = current + added
        entry["author"] = who
        entry["reason"] = reason if not entry.get("reason") or entry["reason"] == reason \
            else f"{entry['reason']}; {reason}"

    elif action == "source":
        if info.get("producers"):
            raise CorrectionError(f"{table} is loaded by {', '.join(info['producers'])} in the scanned code: "
                                  "it is not a source")
        if any((x.get("table") if isinstance(x, dict) else x) == table for x in new["sources"]):
            raise CorrectionError(f"already recorded: {table} is a source")
        if not known:
            notes.append(f"{table} is not seen anywhere in the scanned code")
        new["sources"].append({"table": table, "author": who, "reason": reason})

    elif action == "loaded_by":
        if len(values) != 1:
            raise CorrectionError("loaded_by needs one loader name, e.g. treasury_fx_feed")
        name = values[0]
        if any(e.get("producer") == name and e.get("writes") == table for e in new["edges"]):
            raise CorrectionError(f"already recorded: {name} loads {table}")
        if info.get("producers"):
            notes.append(f"{table} is already loaded by {', '.join(info['producers'])}; it will have several producers")
        e = {"producer": name, "writes": table}
        if reads:
            e["reads"] = reads
        e.update({"author": who, "reason": reason})
        new["edges"].append(e)

    try:
        check_overrides(new)
    except OverrideError as ex:
        raise CorrectionError(str(ex)) from ex
    return new, notes


def impact(cfg: dict, base: Path, candidate: dict, registered: dict[str, str]) -> dict:
    """Scan with the candidate overrides without writing anything, and compare with the last scan."""
    r = run(cfg, base, base / "estate", base / "records", write=False, overrides_data=candidate)
    d = r["diff"]
    reapproval = [t for t in d.get("changed_records", []) if registered.get(t) not in (None, "discovered")]
    return {"diff": d, "reapproval": reapproval, "registered_changed":
            [t for t in d.get("changed_records", []) if t in registered]}


def print_impact(imp: dict) -> None:
    d = imp["diff"]
    if d.get("first_scan"):
        print("  (no previous scan to compare with: run `mig scan` first for an impact preview)")
        return
    shown = False
    for key, label in (("added_edges", "edges added"), ("removed_edges", "edges removed"),
                       ("new_tables", "tables new to the graph"), ("changed_records", "table records that change")):
        if d.get(key):
            shown = True
            print(f"  {label}: {len(d[key])}")
            for x in d[key][:15]:
                print(f"    {x}")
    for t, (a, b) in d.get("level_changes", {}).items():
        shown = True
        print(f"  level: {t} L{a} -> L{b}")
    for t, ch in d.get("flag_changes", {}).items():
        shown = True
        print(f"  flags: {t} " + " ".join([f"+{x}" for x in ch["added"]] + [f"-{x}" for x in ch["removed"]]))
    for t in imp["reapproval"]:
        print(f"  RE-APPROVAL NEEDED after the next scan: {t}")
    if not shown:
        print("  no change to the graph or to any record")
