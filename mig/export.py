"""Export one Teradata table to Parquet, for the reconciliation.

Credentials come only from the environment (TD_HOST, TD_USER, TD_PASSWORD): never from a file, an
argument or a prompt. The columns and their types come from the registered discovery record, so the
export reads exactly the columns the migration is about, typed as the DDL says.

Next to the Parquet files it writes _export_manifest.json: the query, the run date, the row count and
when. It holds no data. `mig reconcile` refuses an export whose row count does not match its manifest
(a partial or edited export).
"""
from __future__ import annotations

import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path

ENV = ("TD_HOST", "TD_USER", "TD_PASSWORD")
BATCH = 50_000
MANIFEST = "_export_manifest.json"  # leading _ : Spark skips it when reading the folder


class ExportError(Exception):
    pass


def connect_from_env():
    missing = [k for k in ENV if not os.environ.get(k)]
    if missing:
        raise ExportError(f"set {', '.join(missing)} in the environment (never in a file or a command)")
    try:
        import teradatasql
    except ImportError as e:
        raise ExportError("pip install teradatasql") from e
    return teradatasql.connect(host=os.environ["TD_HOST"], user=os.environ["TD_USER"],
                               password=os.environ["TD_PASSWORD"])


def spark_type(ddl_type: str):
    from pyspark.sql import types as T

    t = ddl_type.upper().replace(" ", "")
    base = t.split("(")[0]
    if base in ("CHAR", "VARCHAR", "CHARACTER", "CLOB"):
        return T.StringType()
    if base in ("BYTEINT", "SMALLINT", "INT", "INTEGER"):
        return T.IntegerType()
    if base == "BIGINT":
        return T.LongType()
    if base in ("DECIMAL", "NUMERIC", "NUMBER"):
        m = re.match(r"\w+\((\d+)(?:,(\d+))?\)", t)
        return T.DecimalType(int(m.group(1)), int(m.group(2) or 0)) if m else T.DecimalType(38, 10)
    if base in ("FLOAT", "REAL", "DOUBLE"):
        return T.DoubleType()
    if base == "DATE":
        return T.DateType()
    if base == "TIMESTAMP":
        return T.TimestampType()
    return T.StringType()


def query(table: str, columns: list[str], scope: str | None) -> str:
    sql = f"SELECT {', '.join(columns)} FROM {table}"
    return f"{sql} WHERE {scope}" if scope else sql


def export(conn, table: str, columns: dict, scope: str | None, run_date: str, out: Path, spark) -> dict:
    """Read `table` through a DB-API connection and write Parquet to `out`, batch by batch."""
    from pyspark.sql import types as T

    if out.exists() and any(out.iterdir()):
        raise ExportError(f"{out} is not empty; exports are never overwritten")
    names = list(columns)
    schema = T.StructType([T.StructField(c.upper(), spark_type(columns[c].get("type", "")), True)
                           for c in names])
    sql = query(table, names, scope)
    cur = conn.cursor()
    cur.execute(sql)
    rows = 0
    while True:
        batch = cur.fetchmany(BATCH)
        if not batch:
            break
        spark.createDataFrame([tuple(r) for r in batch], schema).write.mode("append").parquet(str(out))
        rows += len(batch)
    cur.close()
    if rows == 0:
        spark.createDataFrame([], schema).write.mode("append").parquet(str(out))
    manifest = {"table": table, "run_date": run_date, "query": sql, "columns": [c.upper() for c in names],
                "row_count": rows, "exported_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    (out / MANIFEST).write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return manifest


def read_manifest(path: Path) -> dict:
    f = path / MANIFEST
    if not f.exists():
        raise ExportError(f"{f} not found: export the Teradata table with python -m mig export")
    return json.loads(f.read_text(encoding="utf-8"))
