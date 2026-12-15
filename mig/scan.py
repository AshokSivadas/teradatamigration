"""Scanner: builds one discovery record per target table from Teradata source files.

Reads, offline:
  * BTEQ scripts       -> statements, line ranges, tables read and written (sqlglot, Teradata dialect)
  * DDL files          -> column types, NOT CASESPECIFIC flags, CHAR columns
  * Azkaban .job files -> job chain and upstream dependencies
  * shell scripts      -> which BTEQ file a job runs, and jobs it triggers afterwards (runtime edges)
Optionally, files exported from a live Teradata system:
  * --columns-csv  export of DBC.ColumnsV (overrides DDL-derived column facts)
  * --usage-csv    90-day usage per table from DBQL (columns: table_name,direct_users)

Usage:
  python -m mig.scan --root sample/teradata --repo-name accelerator-sample --out records
"""
from __future__ import annotations

import argparse
import csv
import json
import re
import subprocess
from pathlib import Path

import sqlglot
from sqlglot import exp

PII_PATTERNS = re.compile(r"(MEMBER_ID|PNR|EMAIL|PHONE|MOBILE|PASSPORT|FIRST_NAME|LAST_NAME|FULL_NAME|DOB|BIRTH)", re.I)


# ----------------------------------------------------------------- SQL splitting
def _strip_comments_keep_lines(text: str) -> str:
    """Blank out comments but keep newlines, so line numbers stay correct."""
    def blank(m: re.Match) -> str:
        return re.sub(r"[^\n]", " ", m.group(0))
    text = re.sub(r"/\*.*?\*/", blank, text, flags=re.S)
    return re.sub(r"--[^\n]*", blank, text)


def split_statements(text: str) -> list[dict]:
    """Split BTEQ or SQL into statements with 1-based start and end lines.
    BTEQ dot-commands (lines starting with '.') are reported separately and not parsed."""
    clean = _strip_comments_keep_lines(text)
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
    return out


def _table_name(t: exp.Table) -> str:
    parts = [p for p in (t.args.get("db"), t.args.get("this")) if p is not None]
    return ".".join(p.name for p in parts).upper()


def analyse_statement(sql: str) -> dict:
    """Return the statement type, target table and source tables."""
    try:
        tree = sqlglot.parse_one(sql, read="teradata")
    except sqlglot.errors.ParseError as e:
        return {"type": "UNPARSED", "error": str(e).splitlines()[0]}
    kind = type(tree).__name__.upper()
    target, sources = None, set()
    if isinstance(tree, (exp.Insert, exp.Delete, exp.Update, exp.Merge, exp.Create)):
        tgt = tree.this if not isinstance(tree.this, exp.Schema) else tree.this.this
        if isinstance(tgt, exp.Table):
            target = _table_name(tgt)
    for t in tree.find_all(exp.Table):
        name = _table_name(t)
        if name and name != target:
            sources.add(name)
    if isinstance(tree, exp.Command):
        kind = sql.split()[0].upper()   # e.g. COLLECT STATISTICS, kept as housekeeping
    return {"type": kind, "target": target, "sources": sorted(sources)}


# ----------------------------------------------------------------- DDL
def parse_ddl(paths: list[Path]) -> dict[str, dict]:
    tables: dict[str, dict] = {}
    for p in paths:
        for st in split_statements(p.read_text(encoding="utf-8")):
            if st["kind"] != "sql":
                continue
            try:
                tree = sqlglot.parse_one(st["sql"], read="teradata")
            except sqlglot.errors.ParseError:
                continue
            if not isinstance(tree, exp.Create) or not isinstance(tree.this, exp.Schema):
                continue
            name = _table_name(tree.this.this)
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
            tables[name] = cols
    return tables


def apply_columns_csv(tables: dict, path: Path) -> None:
    """Overlay an export of DBC.ColumnsV (DatabaseName, TableName, ColumnName, ColumnType, UpperCaseFlag)."""
    with path.open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            name = f"{r['DatabaseName'].strip()}.{r['TableName'].strip()}".upper()
            col = tables.setdefault(name, {}).setdefault(r["ColumnName"].strip().upper(), {})
            col["type_code"] = r.get("ColumnType", "").strip()
            flag = (r.get("UpperCaseFlag") or "").strip().upper()
            if flag in ("N", "U"):
                col["casespecific"] = False
            elif flag == "C":
                col["casespecific"] = True


# ----------------------------------------------------------------- jobs and scripts
def parse_azkaban(job_dir: Path) -> list[dict]:
    jobs = []
    for p in sorted(job_dir.glob("**/*.job")):
        props = {}
        for line in p.read_text(encoding="utf-8").splitlines():
            if "=" in line and not line.strip().startswith("#"):
                k, v = line.split("=", 1)
                props[k.strip()] = v.strip()
        script = None
        m = re.search(r"(\S+\.sh)", props.get("command", ""))
        if m:
            script = m.group(1)
        deps = [d.strip() for d in props.get("dependencies", "").split(",") if d.strip()]
        jobs.append({"job": str(p), "script": script, "dependencies": deps})
    return jobs


def parse_script(root: Path, script: str) -> dict:
    p = Path(script)
    if not p.exists():
        p = root.parent.parent / script if (root.parent.parent / script).exists() else p
    if not p.exists():
        return {"bteq": [], "triggers": []}
    text = p.read_text(encoding="utf-8")
    bteq = re.findall(r"bteq\s*<\s*(\S+\.bteq)", text)
    triggers = re.findall(r"trigger_dag\.sh\s+(\S+)", text)
    return {"bteq": bteq, "triggers": triggers, "path": str(p)}


def git_commit(path: Path) -> str:
    out = subprocess.run(["git", "-C", str(path), "rev-parse", "--short", "HEAD"],
                         capture_output=True, text=True)
    return out.stdout.strip() or "uncommitted"


# ----------------------------------------------------------------- build records
def scan(root: Path, repo_name: str, columns_csv: Path | None = None,
         usage_csv: Path | None = None) -> list[dict]:
    ddl = parse_ddl(sorted((root / "ddl").glob("*.sql")))
    if columns_csv:
        apply_columns_csv(ddl, columns_csv)
    usage = {}
    if usage_csv and usage_csv.exists():
        with usage_csv.open(encoding="utf-8") as f:
            usage = {r["table_name"].upper(): int(r["direct_users"]) for r in csv.DictReader(f)}
    commit = git_commit(root)
    jobs = parse_azkaban(root / "azkaban") if (root / "azkaban").exists() else []
    script_info = {j["job"]: parse_script(root, j["script"]) for j in jobs if j["script"]}

    records = []
    for bteq in sorted((root / "bteq").glob("*.bteq")):
        rel = bteq.as_posix()
        statements = []
        for st in split_statements(bteq.read_text(encoding="utf-8")):
            if st["kind"] == "sql":
                st.update(analyse_statement(st["sql"]))
            st.pop("sql", None)
            statements.append(st)
        targets = {s["target"] for s in statements if s.get("type") == "INSERT" and s.get("target")}
        for target in sorted(targets):
            reads = sorted({src for s in statements if s.get("target") == target for src in s.get("sources", [])})
            chain, waits, edges = [], [], []
            for j in jobs:
                info = script_info.get(j["job"], {})
                if any(Path(b).name == bteq.name for b in info.get("bteq", [])):
                    chain = [j["job"], info.get("path", j["script"]), rel]
                    waits = j["dependencies"]
                    edges = [{"via": info.get("path", j["script"]), "to": f"airflow:{t}"} for t in info["triggers"]]
            cols = ddl.get(target, {})
            rec = {
                "object_id": f"table:{target}",
                "source_refs": {repo_name: f"HEAD@{commit}"},
                "producer": {"type": "bteq", "file": rel,
                             "lines": len(bteq.read_text(encoding="utf-8").splitlines()),
                             "chain": chain},
                "statements": statements,
                "schedule": {"waits": waits},
                "reads": [f"table:{r}" for r in reads],
                "writes": [f"table:{target}"],
                "runtime_edges": edges,
                "columns": cols,
                "source_columns": {r: ddl.get(r, {}) for r in reads},
                "pii": sorted(c for c in cols if PII_PATTERNS.search(c)),
            }
            if target in usage:
                rec["usage_90d"] = {"teradata_direct_users": usage[target]}
            records.append(rec)
    return records


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--root", required=True, help="folder with ddl/, bteq/, azkaban/, scripts/")
    ap.add_argument("--repo-name", required=True, help="name of this source repository in config.yaml")
    ap.add_argument("--out", default="records")
    ap.add_argument("--columns-csv", type=Path)
    ap.add_argument("--usage-csv", type=Path)
    a = ap.parse_args(argv)
    for rec in scan(Path(a.root), a.repo_name, a.columns_csv, a.usage_csv):
        table = rec["object_id"].removeprefix("table:")
        d = Path(a.out) / table
        d.mkdir(parents=True, exist_ok=True)
        (d / "scan.json").write_text(json.dumps(rec, indent=2) + "\n", encoding="utf-8")
        unparsed = [s for s in rec["statements"] if s.get("type") == "UNPARSED"]
        print(f"{table}: reads {len(rec['reads'])} table(s), {len(rec['statements'])} statement(s), "
              f"{len(unparsed)} unparsed, {len(rec['runtime_edges'])} runtime edge(s) -> {d / 'scan.json'}")


if __name__ == "__main__":
    main()
