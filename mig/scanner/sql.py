"""SQL helpers shared by the parsers: comment stripping, statement splitting, statement analysis."""
from __future__ import annotations

import re

import sqlglot
from sqlglot import exp

DYNAMIC_SQL = re.compile(r"\b(DBC\.SysExecSQL|EXECUTE\s+IMMEDIATE)\b", re.I)
CALL = re.compile(r"^\s*CALL\s+([\w$#]+\.[\w$#]+|[\w$#]+)\s*\(", re.I)


def strip_comments_keep_lines(text: str) -> str:
    """Blank out comments and keep newlines, so line numbers stay correct."""
    def blank(m: re.Match) -> str:
        return re.sub(r"[^\n]", " ", m.group(0))
    text = re.sub(r"/\*.*?\*/", blank, text, flags=re.S)
    return re.sub(r"--[^\n]*", blank, text)


def split_statements(text: str) -> list[dict]:
    """Split BTEQ or SQL into statements with 1-based start and end lines.
    BTEQ dot-commands (lines starting with '.') are reported separately and not parsed."""
    clean = strip_comments_keep_lines(text)
    out, buf, start = [], [], None
    for n, line in enumerate(clean.splitlines(), start=1):
        if not buf and line.strip().startswith("."):
            out.append({"kind": "bteq_command", "sql": line.strip(), "start": n, "end": n})
            continue
        if line.strip() and start is None:
            start = n
        if start is not None:
            buf.append(line)
            if line.rstrip().endswith(";"):
                out.append({"kind": "sql", "sql": "\n".join(buf).strip().rstrip(";"), "start": start, "end": n})
                buf, start = [], None
    if buf:
        out.append({"kind": "sql", "sql": "\n".join(buf).strip(), "start": start, "end": start + len(buf) - 1})
    return out


def table_name(t: exp.Table) -> str:
    parts = [p for p in (t.args.get("db"), t.args.get("this")) if p is not None]
    return ".".join(p.name for p in parts).upper()


def analyse_statement(sql: str) -> dict:
    """Statement type, target table and source tables. Never raises: a statement
    sqlglot cannot read is returned as UNPARSED with the first line of the error."""
    call = CALL.match(sql)
    if call:
        return {"type": "CALL", "target": None, "sources": [], "calls": call.group(1).upper()}
    try:
        tree = sqlglot.parse_one(sql, read="teradata")
    except Exception as e:  # ParseError, TokenError, and sqlglot internals
        return {"type": "UNPARSED", "error": (str(e).splitlines() or [type(e).__name__])[0][:200]}
    if tree is None:
        return {"type": "UNPARSED", "error": "empty parse"}
    kind = type(tree).__name__.upper()
    target = None
    if isinstance(tree, (exp.Insert, exp.Delete, exp.Update, exp.Merge, exp.Create)):
        tgt = tree.this.this if isinstance(tree.this, exp.Schema) else tree.this
        if isinstance(tgt, exp.Table):
            target = table_name(tgt)
    alias_target = None
    if isinstance(tree, exp.Update) and target and "." not in target:
        # Teradata: UPDATE m FROM SCHEMA.T m, ...  -> the target is the table behind alias m
        for t in tree.find_all(exp.Table):
            if (t.alias or "").upper() == target and t.args.get("db") is not None:
                alias_target, target = target, table_name(t)
                break
    ctes = {c.alias_or_name.upper() for c in tree.find_all(exp.CTE)}
    sources = set()
    for t in tree.find_all(exp.Table):
        name = table_name(t)
        if name and name != target and name != alias_target and name not in ctes:
            sources.add(name)
    if isinstance(tree, exp.Command):
        kind = " ".join(sql.split()[:2]).upper() if sql.upper().startswith("COLLECT") else sql.split()[0].upper()
    if isinstance(tree, exp.Insert) and not tree.find(exp.Select):
        kind = "INSERT_VALUES"
    if isinstance(tree, exp.Create):
        kind = f"CREATE_{(tree.args.get('kind') or 'TABLE').upper()}"
    return {"type": kind, "target": target, "sources": sorted(sources)}
