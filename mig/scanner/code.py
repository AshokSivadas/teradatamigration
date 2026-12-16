"""Parsers for code that reads and writes tables: BTEQ / SQL scripts and stored procedures.

Both return the same "code object":
  {id, kind, repo, path, lines, name, statements, writes, reads, calls, internal, dynamic_sql, unparsed}
Statements keep 1-based line numbers so they can be cited as evidence.
"""
from __future__ import annotations

import re

from .sql import DYNAMIC_SQL, analyse_statement, split_statements, strip_comments_keep_lines

WRITE_TYPES = {"INSERT", "INSERT_VALUES", "UPDATE", "DELETE", "MERGE", "CREATE_TABLE"}
PROC_HEADER = re.compile(r"^\s*(?:REPLACE|CREATE)\s+PROCEDURE\s+([\w$#]+(?:\.[\w$#]+)?)", re.I | re.M)
VOLATILE = re.compile(r"\bCREATE\s+(?:MULTISET\s+|SET\s+)?(?:GLOBAL\s+TEMPORARY\s+|VOLATILE\s+)(?:MULTISET\s+|SET\s+)?TABLE\s+([\w$#.]+)", re.I)
DML_START = re.compile(
    r"^\s*(INSERT\s+INTO|INS\s|MERGE\s+INTO|DELETE\s+FROM|DELETE\s+[\w.]+\s+ALL|DEL\s|UPDATE\s|"
    r"CREATE\s+(?:MULTISET\s+|SET\s+)?(?:VOLATILE\s+|GLOBAL\s+TEMPORARY\s+)?(?:MULTISET\s+|SET\s+)?TABLE\s|"
    r"SELECT\s|SEL\s|CALL\s|COLLECT\s+STAT)", re.I)
# Control lines that separate statements inside one ';'-terminated piece of a procedure body.
BLOCK_LINE = re.compile(r"^\s*(DO|BEGIN|ELSE|.*\bTHEN|.*\bCURSOR\s+FOR)\s*$", re.I)
CURSOR_FOR = re.compile(r"\bCURSOR\s+FOR\s*$", re.I)


def _finish(obj: dict) -> dict:
    """Fill writes, reads, calls from the statements, resolving volatile tables to real sources."""
    internal = set(obj.get("internal", []))
    vt_sources: dict[str, set] = {}
    for s in obj["statements"]:              # statements are in order, so earlier VTs resolve first
        t = s.get("target")
        if t in internal:
            vt_sources.setdefault(t, set())
            for src in s.get("sources", []) + s.get("loop_sources", []):
                vt_sources[t] |= vt_sources.get(src, {src}) if src in internal else {src}

    def real(names):
        out = set()
        for n in names:
            out |= vt_sources.get(n, set()) if n in internal else {n}
        return out - internal

    writes, reads, calls = set(), set(), set()
    for s in obj["statements"]:
        typ, t = s.get("type"), s.get("target")
        s["resolved_sources"] = sorted(real(s.get("sources", []) + s.get("loop_sources", [])))
        if typ in WRITE_TYPES and t and t not in internal:
            writes.add(t)
        reads |= set(s["resolved_sources"])
        if s.get("calls"):
            calls.add(s["calls"])
    obj["writes"] = sorted(writes)
    obj["reads"] = sorted(reads)
    obj["calls"] = sorted(c for c in calls if not DYNAMIC_SQL.search(c))
    obj["unparsed"] = sum(1 for s in obj["statements"] if s.get("type") == "UNPARSED")
    return obj


def parse_script(text: str, repo: str, path: str) -> dict:
    """A BTEQ script or a plain SQL script."""
    statements = []
    for st in split_statements(text):
        if st["kind"] == "sql":
            st.update(analyse_statement(st["sql"]))
            st["_sql"] = st["sql"]          # kept in memory for column mapping; not written to records
        st.pop("sql", None)
        statements.append(st)
    internal = sorted({m.group(1).upper() for m in VOLATILE.finditer(strip_comments_keep_lines(text))})
    obj = {"id": f"script:{repo}:{path}", "kind": "bteq" if path.endswith(".bteq") else "sql_script",
           "repo": repo, "path": path, "lines": len(text.splitlines()), "name": path.rsplit("/", 1)[-1],
           "statements": statements, "internal": internal,
           "dynamic_sql": bool(DYNAMIC_SQL.search(strip_comments_keep_lines(text)))}
    return _finish(obj)


def _clean_for_parse(sql: str) -> str:
    sql = re.sub(r"(?is)^(\s*SEL(?:ECT)?\b.*?)\bINTO\s+[:\w\s,]+?\bFROM\b", r"\1 FROM", sql)  # SELECT .. INTO :v
    return re.sub(r"(?<![\w:]):(\w+)", r"\1", sql)                                            # :host_var -> host_var


def parse_procedure(text: str, repo: str, path: str) -> dict:
    """A stored procedure. The body is split on ';', then each piece is cut into DML statements:
    a statement starts at a line that begins with a DML keyword and ends before the next such line
    or a control line (DO, THEN, END IF, ...). Control flow itself is not parsed."""
    clean = strip_comments_keep_lines(text)
    m = PROC_HEADER.search(clean)
    name = m.group(1).upper() if m else path.rsplit("/", 1)[-1].rsplit(".", 1)[0].upper()
    lines = clean.splitlines()
    statements: list[dict] = []
    loop_sources: list[str] = []          # sources of the cursor of the FOR loop we are in
    loop_depth = 0
    for piece in split_statements(text):
        if piece["kind"] != "sql":
            continue
        plines = lines[piece["start"] - 1: piece["end"]]
        # a DML line starts a statement only if it is the first one, or follows a control line
        starts, seen = [], False
        for i, ln in enumerate(plines):
            if DML_START.match(ln) and (not seen or (i > 0 and BLOCK_LINE.match(plines[i - 1]))):
                starts.append(i)
                seen = True
        for k, i in enumerate(starts):
            j = i + 1
            while j < len(plines) and (j not in starts) and not BLOCK_LINE.match(plines[j]):
                j += 1
            chunk = "\n".join(plines[i:j]).strip().rstrip(";")
            prev = plines[i - 1] if i > 0 else ""
            st = {"kind": "sql", "start": piece["start"] + i, "end": piece["start"] + j - 1}
            st["_sql"] = _clean_for_parse(chunk)
            st.update(analyse_statement(st["_sql"]))
            if CURSOR_FOR.search(prev):
                st["role"] = "cursor"
                loop_sources = st.get("sources", [])
                loop_depth += 1
            elif loop_depth and st.get("type") in WRITE_TYPES:
                st["loop_sources"] = loop_sources
            if DYNAMIC_SQL.search(chunk):
                st["dynamic_sql"] = True
            statements.append(st)
        if re.search(r"^\s*END\s+FOR\b", "\n".join(plines), re.I | re.M):
            loop_depth, loop_sources = max(0, loop_depth - 1), []
    params = re.findall(r"\b(?:IN|OUT|INOUT)\s+([A-Za-z_][\w$#]*)\s+\w", clean[m.end():].split("BEGIN", 1)[0], re.I) if m else []
    declared = re.findall(r"^\s*DECLARE\s+([A-Za-z_][\w$#]*)\s+(?!CURSOR|EXIT|CONTINUE|HANDLER)", clean, re.I | re.M)
    obj = {"id": f"proc:{name}", "kind": "stored_procedure",
           "variables": sorted({v.upper() for v in params + declared}), "repo": repo, "path": path,
           "lines": len(text.splitlines()), "name": name, "statements": statements,
           "internal": sorted({m.group(1).upper() for m in VOLATILE.finditer(clean)}),
           "dynamic_sql": bool(DYNAMIC_SQL.search(clean))}
    return _finish(obj)


def is_procedure(text: str) -> bool:
    return bool(PROC_HEADER.search(strip_comments_keep_lines(text)))
