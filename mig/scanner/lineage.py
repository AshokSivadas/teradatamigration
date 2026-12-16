"""End-to-end column lineage: join the per-table column mappings into chains that run from each target
column back to where its data comes from.

A chain stops at:
  external         a source outside Teradata (file, Oracle table, API)
  no_producer      a Teradata table whose loader was not found (or declared_source in overrides)
  system           a value with no source column (CURRENT_DATE, a literal, a parameter)
  row_count        COUNT(*) of a table's rows
  not_mapped       a table with a producer whose mapping does not include the column (view, manual, dynamic SQL)
  cycle            the chain comes back to a column it has already passed
"""
from __future__ import annotations

MAX_PATHS = 200        # per target column; a very wide fan-in is cut and marked
FIELDS = ["target_table", "target_column", "origin", "origin_kind", "hops", "transformed", "path"]


def build(records: dict, tables: dict) -> dict[str, list[dict]]:
    """records: {TABLE: scan record}; tables: graph tables with flags. Returns {TABLE: [lineage rows]}."""
    index: dict[tuple[str, str], list[dict]] = {}
    for t, rec in records.items():
        for r in rec["mapping"]["columns"]:
            if r["kind"] not in ("not_loaded", "unmapped"):
                index.setdefault((t, r["target_column"]), []).append(r)

    def terminal_kind(table: str, col: str) -> str:
        if table.startswith("external:"):
            return "external"
        if col == "*":
            return "row_count"
        info = tables.get(f"table:{table}", {})
        if not info.get("producers"):
            return "declared_source" if "declared_source" in info.get("flags", []) else "no_producer"
        return "not_mapped"

    def split(src: str) -> tuple[str, str]:
        t, _, c = src.rpartition(".")
        return t, c

    def step_text(r: dict, many: bool) -> str:
        who = f" {{{r['producer'].split(':')[-1]}}}" if many else ""
        rule = "" if r["kind"] == "direct" else f" = {r['rule']}"
        return f"{r['target_table']}.{r['target_column']}{rule}{who}"

    out: dict[str, list[dict]] = {}
    for t, rec in records.items():
        rows = []
        for col in dict.fromkeys(r["target_column"] for r in rec["mapping"]["columns"]):
            paths: list[dict] = []

            def walk(table, column, steps, transformed, seen):
                if len(paths) >= MAX_PATHS:
                    return
                options = index.get((table, column))
                if not options:
                    paths.append({"origin": f"{table}.{column}", "origin_kind": terminal_kind(table, column),
                                  "steps": steps, "transformed": transformed})
                    return
                if (table, column) in seen:
                    paths.append({"origin": f"{table}.{column}", "origin_kind": "cycle",
                                  "steps": steps, "transformed": transformed})
                    return
                many = len(options) > 1
                for r in options:
                    here = steps + [step_text(r, many)]
                    tr = transformed or r["kind"] == "derived"
                    if r["kind"] == "system" or not r["sources"]:
                        paths.append({"origin": f"(system) {r['rule']}", "origin_kind": "system",
                                      "steps": here, "transformed": tr})
                        continue
                    for src in r["sources"]:
                        st, sc = split(src)
                        walk(st, sc, here, tr, seen | {(table, column)})

            walk(t, col, [], False, frozenset())
            if not paths:
                paths.append({"origin": "", "origin_kind": "not_loaded", "steps": [f"{t}.{col}"],
                              "transformed": False})
            for p in paths:
                rows.append({"target_table": t, "target_column": col, "origin": p["origin"],
                             "origin_kind": p["origin_kind"], "hops": max(len(p["steps"]) - 1, 0),
                             "transformed": "Y" if p["transformed"] else "N",
                             "path": " <- ".join(p["steps"] + ([p["origin"]] if p["origin_kind"] != "system" else []))})
            if len(paths) >= MAX_PATHS:
                rows.append({"target_table": t, "target_column": col, "origin": "", "origin_kind": "truncated",
                             "hops": "", "transformed": "", "path": f"more than {MAX_PATHS} paths; cut"})
        out[t] = rows
    return out
