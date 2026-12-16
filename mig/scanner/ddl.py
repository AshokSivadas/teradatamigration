"""DDL parser: column types and NOT CASESPECIFIC flags, plus view definitions."""
from __future__ import annotations

import csv
from pathlib import Path

import sqlglot
from sqlglot import exp

from .sql import analyse_statement, split_statements, table_name


def parse_ddl_text(text: str) -> tuple[dict[str, dict], list[dict]]:
    """Return (tables, views). tables: {SCHEMA.T: {COL: {type, casespecific}}}.
    views: [{name, sources, start, end}]."""
    tables: dict[str, dict] = {}
    views: list[dict] = []
    for st in split_statements(text):
        if st["kind"] != "sql":
            continue
        try:
            tree = sqlglot.parse_one(st["sql"], read="teradata")
        except Exception:
            continue
        if not isinstance(tree, exp.Create):
            continue
        if (tree.args.get("kind") or "").upper() == "VIEW":
            a = analyse_statement(st["sql"])
            views.append({"name": a.get("target"), "sources": a.get("sources", []),
                          "start": st["start"], "end": st["end"]})
            continue
        if not isinstance(tree.this, exp.Schema):
            continue
        cols = {}
        for c in tree.this.expressions:
            if not isinstance(c, exp.ColumnDef):
                continue
            kind = c.args.get("kind")
            col = {"type": kind.sql("teradata") if kind else "UNKNOWN"}
            for con in c.constraints:
                if isinstance(con.kind, exp.CaseSpecificColumnConstraint):
                    col["casespecific"] = not bool(con.kind.args.get("not_"))
            if col["type"].upper().startswith(("CHAR", "VARCHAR")) and "casespecific" not in col:
                col["casespecific"] = False    # Teradata-mode default
            cols[c.name.upper()] = col
        tables[table_name(tree.this.this)] = cols
    return tables, views


def parse_ddl(paths: list[Path]) -> dict[str, dict]:
    tables: dict[str, dict] = {}
    for p in paths:
        tables.update(parse_ddl_text(p.read_text(encoding="utf-8"))[0])
    return tables


def apply_columns_csv(tables: dict, path: Path) -> None:
    """Overlay an export of DBC.ColumnsV (DatabaseName, TableName, ColumnName, ColumnType, UpperCaseFlag)."""
    with path.open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            name = f"{r['DatabaseName'].strip()}.{r['TableName'].strip()}".upper()
            col = tables.setdefault(name, {}).setdefault(r["ColumnName"].strip().upper(), {})
            col["type_code"] = r.get("ColumnType", "").strip()
            col.setdefault("type", r.get("ColumnType", "").strip() or "UNKNOWN")
            flag = (r.get("UpperCaseFlag") or "").strip().upper()
            if flag in ("N", "U"):
                col["casespecific"] = False
            elif flag == "C":
                col["casespecific"] = True
