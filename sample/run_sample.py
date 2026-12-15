"""Runs the sample parallel run offline: the converted job on the seed data, compared with
the Teradata output.

Old side (Teradata output), in order of preference:
  1. sample/out/teradata/  - a real export from the Teradata trial (scripts/run_on_teradata_trial.py)
  2. sample/expected_teradata_output.csv - the output Teradata gives for seed.sql on run date
     2026-12-15, worked out by hand from the BTEQ logic (used until a real export exists)

New side: the converted PySpark job, run on the same seed rows.

Usage (repository root):  python sample/run_sample.py
Then:                     python -m mig reconcile DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR \
                              --old sample/out/old --new sample/out/new --keys BOOKING_ITEM_ID
"""
from __future__ import annotations

import csv
import importlib.util
import sys
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import sqlglot
from sqlglot import exp
from pyspark.sql import SparkSession
from pyspark.sql.types import (DateType, DecimalType, StringType, StructField, StructType,
                               TimestampType)

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "sample" / "out"
RUN_DATE = date(2026, 12, 15)
TYPES = {"VARCHAR": StringType(), "CHAR": StringType(), "DATE": DateType(),
         "DECIMAL": DecimalType(12, 2), "TIMESTAMP": TimestampType()}


def ddl_schemas() -> dict[str, StructType]:
    sys.path.insert(0, str(ROOT))
    from mig.scan import parse_ddl
    tables = parse_ddl([ROOT / "sample/teradata/ddl/booking_tables.sql"])
    return {t: StructType([StructField(c, TYPES[v["type"].split("(")[0].upper()]) for c, v in cols.items()])
            for t, cols in tables.items()}


def literal(e: exp.Expression):
    """Convert a Teradata literal from seed.sql to a Python value."""
    if isinstance(e, exp.Null):
        return None
    if isinstance(e, (exp.Cast, exp.TsOrDsToDate)) or e.key in ("date", "timestamp"):
        text = e.find(exp.Literal).this
        return datetime.fromisoformat(text) if " " in text else date.fromisoformat(text)
    if isinstance(e, exp.Literal):
        return e.this if e.is_string else Decimal(e.this)
    raise ValueError(f"unsupported literal {e.sql()}")


def seed_rows() -> dict[str, list[tuple]]:
    rows: dict[str, list[tuple]] = {}
    for stmt in sqlglot.parse((ROOT / "sample/teradata/seed/seed.sql").read_text(), read="teradata"):
        if not isinstance(stmt, exp.Insert):
            continue
        table = ".".join(p.name for p in (stmt.this.args["db"], stmt.this.this)).upper()
        for tup in stmt.expression.expressions:
            rows.setdefault(table, []).append(tuple(literal(v) for v in tup.expressions))
    return rows


def load_job():
    path = ROOT / "output/pyspark/DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR/job_booking_item_member_attr.py"
    spec = importlib.util.spec_from_file_location("job", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main() -> None:
    spark = SparkSession.builder.master("local[1]").appName("sample-run").getOrCreate()
    schemas, rows = ddl_schemas(), seed_rows()
    inputs = {}
    for table in ("DM_ORDER.BOOKING_ITEM", "ADS_DOMAIN.MEMBER_TIER_HIST"):
        df = spark.createDataFrame(rows[table], schemas[table])
        df.write.mode("overwrite").parquet(str(OUT / "input" / table))
        inputs[table] = df
        print(f"Input {table}: {df.count()} rows")

    job = load_job()
    new = job.build(spark, {"booking_item": inputs["DM_ORDER.BOOKING_ITEM"],
                            "member_tier_hist": inputs["ADS_DOMAIN.MEMBER_TIER_HIST"],
                            "run_date": RUN_DATE}).select(job.OUTPUT_COLUMNS)
    new.write.mode("overwrite").parquet(str(OUT / "new"))
    print(f"New (PySpark job): {new.count()} rows -> sample/out/new")

    real = OUT / "teradata"
    if real.exists():
        old = spark.read.parquet(str(real))
        source = "Teradata trial export"
    else:
        target = schemas["DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR"]
        with (ROOT / "sample/expected_teradata_output.csv").open() as f:
            recs = []
            for r in csv.DictReader(f):
                recs.append(tuple(
                    None if r[c] == "" else
                    date.fromisoformat(r[c]) if isinstance(field.dataType, DateType) else
                    Decimal(r[c]) if isinstance(field.dataType, DecimalType) else r[c]
                    for c, field in ((fl.name, fl) for fl in target.fields)))
        old = spark.createDataFrame(recs, target)
        source = "hand-derived expected output"
    old.write.mode("overwrite").parquet(str(OUT / "old"))
    print(f"Old ({source}): {old.count()} rows -> sample/out/old")
    spark.stop()


if __name__ == "__main__":
    main()
