"""Run the converted jobs of one table for one run date: locally, or as the script of an AWS Glue job.

This file is self-contained (standard library and PySpark only) because `mig run --on aws` uploads it
as the Glue job script. The same functions run locally.

Storage, under one root (a local folder, or s3://bucket/prefix on AWS):
  tables/<SCHEMA.TABLE>/           input tables (loaded by `mig load-inputs`, or replicated in AWS)
  shadow/<TARGET>/<run date>/      the target table as it stands after that run date (the parallel
                                   run's shadow table; `mig reconcile` compares it with Teradata)

Each run date is built from the latest snapshot before it, so re-running a date gives the same result
and never stacks rows twice.

Job contract (see the teradata-to-pyspark skill): TARGET, READS, OUTPUT_COLUMNS, WRITE_MODE and a pure
build(inputs, params). params = {"run_date": date, plus the procedure's own parameters in lower case
without the P_ prefix, e.g. batch_id}. Only "append" and "overwrite" are run here.
"""
from __future__ import annotations

import argparse
import importlib
import json
import sys
from datetime import date

RUNNABLE = {"append", "overwrite"}


class RunError(Exception):
    pass


def _spark_type(ddl_type: str):
    import re

    from pyspark.sql import types as T
    t = ddl_type.upper().replace(" ", "")
    base = t.split("(")[0]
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


def _exists(spark, path: str) -> bool:
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def _list_dirs(spark, path: str) -> list[str]:
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(p):
        return []
    return sorted(s.getPath().getName() for s in fs.listStatus(p) if s.isDirectory())


def previous_snapshot(spark, root: str, target: str, run_date: str) -> str | None:
    dates = [d for d in _list_dirs(spark, f"{root}/shadow/{target}") if d < run_date]
    return f"{root}/shadow/{target}/{dates[-1]}" if dates else None


def run(spark, root: str, target: str, jobs: list[str], run_date: str, params: dict,
        target_columns: dict) -> dict:
    """Run `jobs` (module names, importable) in order; write the shadow snapshot for run_date."""
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    schema = T.StructType([T.StructField(c, _spark_type(m.get("type", "")), True)
                           for c, m in target_columns.items()])
    base = previous_snapshot(spark, root, target, run_date)
    current = spark.read.parquet(base) if base else spark.createDataFrame([], schema)
    current = current.select([F.col(c).cast(schema[c].dataType) for c in target_columns]).cache()
    p = {"run_date": date.fromisoformat(run_date), **params}
    counts = {}
    for name in jobs:
        mod = importlib.reload(sys.modules[name]) if name in sys.modules else importlib.import_module(name)
        if mod.TARGET != target:
            raise RunError(f"{name}: TARGET is {mod.TARGET}, not {target}")
        if mod.WRITE_MODE not in RUNNABLE:
            raise RunError(f"{name}: WRITE_MODE {mod.WRITE_MODE!r} is not run by this runner yet")
        inputs = {}
        for t in mod.READS:
            if t == target:
                inputs[t] = current
            elif _exists(spark, f"{root}/tables/{t}"):
                inputs[t] = spark.read.parquet(f"{root}/tables/{t}")
            else:
                raise RunError(f"{name}: input {t} not found under {root}/tables/")
        try:
            out = mod.build(inputs, p)
        except KeyError as e:
            raise RunError(f"{name}: build() needs params[{e}]; pass it with --param") from e
        out = out.select([F.col(c).cast(schema[c].dataType) for c in target_columns]).cache()
        counts[name] = out.count()
        current = (current.unionByName(out) if mod.WRITE_MODE == "append" else out).cache()
    snapshot = f"{root}/shadow/{target}/{run_date}"
    current.write.mode("overwrite").parquet(snapshot)
    total = spark.read.parquet(snapshot).count()
    return {"target": target, "run_date": run_date, "base": base, "rows_written_by_job": counts,
            "rows_after_run": total, "snapshot": snapshot}


def main(argv: list[str] | None = None) -> None:
    """Glue job entry point. Glue adds its own arguments, so unknown ones are ignored."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", required=True)
    ap.add_argument("--target", required=True)
    ap.add_argument("--jobs", required=True, help="comma-separated module names, in run order")
    ap.add_argument("--run-date", required=True)
    ap.add_argument("--params", default="{}", help="JSON")
    ap.add_argument("--target-columns", required=True, help="JSON {column: {type: ...}}")
    a, _ = ap.parse_known_args(argv if argv is not None else sys.argv[1:])
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName(f"mig-run-{a.target}").getOrCreate()
    result = run(spark, a.root, a.target, a.jobs.split(","), a.run_date, json.loads(a.params),
                 json.loads(a.target_columns))
    print("MIG_RUN_RESULT " + json.dumps(result))   # counts and paths only: no data in the logs


if __name__ == "__main__":
    main()
