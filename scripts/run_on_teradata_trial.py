"""Runs the sample against a live Teradata system (for example a ClearScape Analytics trial).

What it does:
  1. --setup: creates the three sample databases, the tables (sample/teradata/ddl) and the
     seed rows (sample/teradata/seed/seed.sql)
  2. runs the BTEQ load (sample/teradata/bteq/booking_item_member_attr.bteq) statement by
     statement, with CURRENT_DATE replaced by the run date so Teradata and PySpark use the
     same date; BTEQ dot-commands and COLLECT STATISTICS are skipped
  3. exports DBC.ColumnsV for the sample tables to sample/teradata_metadata/dbc_columns.csv
     (feed it to the scanner with --columns-csv)
  4. exports the target table to sample/out/teradata/ as Parquet; sample/run_sample.py then
     uses it as the old side of the comparison instead of the hand-derived expected output

Credentials come from environment variables only; never put them in files or commit them:
  TD_HOST, TD_USER, TD_PASSWORD

Usage (repository root):
  pip install teradatasql pyarrow
  python scripts/run_on_teradata_trial.py --setup --run-date 2026-12-15
  python sample/run_sample.py
  python -m mig reconcile DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR --old sample/out/old --new sample/out/new --keys BOOKING_ITEM_ID
"""
from __future__ import annotations

import argparse
import csv
import os
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from mig.scanner.sql import split_statements  # noqa: E402

DATABASES = ["DM_ORDER", "ADS_DOMAIN", "DM_DOMAIN"]
TABLES = [("DM_ORDER", "BOOKING_ITEM"), ("ADS_DOMAIN", "MEMBER_TIER_HIST"),
          ("DM_DOMAIN", "BOOKING_ITEM_MEMBER_ATTR")]
TARGET = ("DM_DOMAIN", "BOOKING_ITEM_MEMBER_ATTR")


def executable_statements(path: Path, run_date: str | None = None) -> list[str]:
    """SQL statements from a BTEQ or SQL file, ready for the driver."""
    out = []
    for st in split_statements(path.read_text(encoding="utf-8")):
        if st["kind"] != "sql":
            continue
        sql = path.read_text(encoding="utf-8").splitlines()[st["start"] - 1:st["end"]]
        text = "\n".join(sql).strip().rstrip(";")
        if re.match(r"^\s*COLLECT\s+STAT", text, re.I):
            continue
        if run_date:
            text = re.sub(r"\bCURRENT_DATE\b", f"DATE '{run_date}'", text, flags=re.I)
        out.append(text)
    return out


def connect():
    import teradatasql
    missing = [v for v in ("TD_HOST", "TD_USER", "TD_PASSWORD") if not os.environ.get(v)]
    if missing:
        sys.exit(f"Set these environment variables first: {', '.join(missing)}")
    return teradatasql.connect(host=os.environ["TD_HOST"], user=os.environ["TD_USER"],
                               password=os.environ["TD_PASSWORD"])


def setup(cur, perm_mb: int) -> None:
    user = os.environ["TD_USER"]
    for db in DATABASES:
        try:
            cur.execute(f"CREATE DATABASE {db} FROM {user} AS PERM = {perm_mb * 1024 * 1024}")
            print(f"Created database {db}")
        except Exception as e:                       # already exists
            print(f"Database {db}: {str(e).splitlines()[0][:100]}")
    for db, table in TABLES:
        try:
            cur.execute(f"DROP TABLE {db}.{table}")
        except Exception:
            pass
    for sql in executable_statements(ROOT / "sample/teradata/ddl/booking_tables.sql"):
        cur.execute(sql)
    for sql in executable_statements(ROOT / "sample/teradata/seed/seed.sql"):
        cur.execute(sql)
    print("Tables created and seed rows loaded.")


def run_bteq(cur, run_date: str) -> None:
    for sql in executable_statements(ROOT / "sample/teradata/bteq/booking_item_member_attr.bteq", run_date):
        cur.execute(sql)
    cur.execute(f"SELECT COUNT(*) FROM {TARGET[0]}.{TARGET[1]}")
    print(f"BTEQ logic ran: {cur.fetchone()[0]} rows in {TARGET[0]}.{TARGET[1]}")


def export_columns(cur) -> None:
    out = ROOT / "sample/teradata_metadata/dbc_columns.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    where = " OR ".join(f"(DatabaseName = '{d}' AND TableName = '{t}')" for d, t in TABLES)
    cur.execute("SELECT TRIM(DatabaseName), TRIM(TableName), TRIM(ColumnName), TRIM(ColumnType), "
                f"UpperCaseFlag FROM DBC.ColumnsV WHERE {where} ORDER BY 1, 2, ColumnId")
    with out.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["DatabaseName", "TableName", "ColumnName", "ColumnType", "UpperCaseFlag"])
        w.writerows(cur.fetchall())
    print(f"Column metadata -> {out.relative_to(ROOT)}")


def export_target(cur) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq
    cur.execute(f"SELECT * FROM {TARGET[0]}.{TARGET[1]} ORDER BY BOOKING_ITEM_ID")
    cols = [d[0] for d in cur.description]
    rows = cur.fetchall()
    table = pa.table({c: [r[i] for r in rows] for i, c in enumerate(cols)})
    out = ROOT / "sample/out/teradata"
    out.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, out / "part-00000.parquet")
    print(f"Teradata output: {len(rows)} rows -> {out.relative_to(ROOT)}")


def main() -> None:
    ap = argparse.ArgumentParser(description="Run the sample on a live Teradata system")
    ap.add_argument("--setup", action="store_true", help="create databases, tables and seed rows")
    ap.add_argument("--run-date", default="2026-12-15")
    ap.add_argument("--perm-mb", type=int, default=50)
    a = ap.parse_args()
    with connect() as con, con.cursor() as cur:
        if a.setup:
            setup(cur, a.perm_mb)
        run_bteq(cur, a.run_date)
        export_columns(cur)
        export_target(cur)


if __name__ == "__main__":
    main()
