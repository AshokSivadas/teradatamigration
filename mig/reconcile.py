"""Compare the old (Teradata) output with the new (PySpark) output, key by key.

During the parallel run, export the Teradata table (or read it over JDBC) and read
the new job's shadow table, then call reconcile_dataframes(). The result is clean
only when there are no missing rows, no extra rows and no differing values.

Teradata behaviours handled before comparing (they cause false differences):
  * CHAR columns are padded with spaces  -> trailing spaces are trimmed on both sides
  * NOT CASESPECIFIC text compares regardless of case -> pass those columns in
    `case_insensitive` to compare them in lower case
"""
from __future__ import annotations

from datetime import datetime, timezone


def _normalise(df, case_insensitive: set[str]):
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType

    for field in df.schema.fields:
        if isinstance(field.dataType, StringType):
            col = F.rtrim(F.col(field.name))
            if field.name.upper() in case_insensitive:
                col = F.lower(col)
            df = df.withColumn(field.name, col)
    return df


def reconcile_dataframes(old, new, keys: list[str], case_insensitive: list[str] | None = None,
                         sample: int = 20) -> dict:
    from pyspark.sql import functions as F

    ci = {c.upper() for c in (case_insensitive or [])}
    old_cols = {c.upper(): c for c in old.columns}
    new_cols = {c.upper(): c for c in new.columns}
    schema_diff = {
        "only_in_old": sorted(set(old_cols) - set(new_cols)),
        "only_in_new": sorted(set(new_cols) - set(old_cols)),
    }
    common = [c for c in old_cols if c in new_cols]
    o = _normalise(old.select([F.col(old_cols[c]).alias(c) for c in common]), ci)
    n = _normalise(new.select([F.col(new_cols[c]).alias(c) for c in common]), ci)
    keys_u = [k.upper() for k in keys]
    values = [c for c in common if c not in keys_u]

    old_count, new_count = o.count(), n.count()
    missing = o.join(n, keys_u, "left_anti")          # in old, not in new
    extra = n.join(o, keys_u, "left_anti")            # in new, not in old
    joined = o.alias("o").join(n.alias("n"), keys_u, "inner")
    col_diffs = {}
    for c in values:
        cnt = joined.filter(~F.col(f"o.{c}").eqNullSafe(F.col(f"n.{c}"))).count()
        if cnt:
            col_diffs[c] = cnt
    dup_keys_new = n.groupBy(keys_u).count().filter("count > 1").count()

    missing_count, extra_count = missing.count(), extra.count()
    clean = (not schema_diff["only_in_old"] and not schema_diff["only_in_new"]
             and missing_count == 0 and extra_count == 0 and not col_diffs and dup_keys_new == 0)
    return {
        "run_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "clean": clean,
        "row_count_old": old_count,
        "row_count_new": new_count,
        "missing_in_new": missing_count,
        "extra_in_new": extra_count,
        "duplicate_keys_in_new": dup_keys_new,
        "columns_with_differences": col_diffs,
        "schema_differences": schema_diff,
        "sample_missing": [r.asDict() for r in missing.limit(sample).collect()],
        "sample_extra": [r.asDict() for r in extra.limit(sample).collect()],
    }


def reconcile_paths(old_path: str, new_path: str, keys: list[str], fmt: str = "parquet",
                    case_insensitive: list[str] | None = None) -> dict:
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("mig-reconcile").getOrCreate()
    old = spark.read.format(fmt).load(old_path)
    new = spark.read.format(fmt).load(new_path)
    return reconcile_dataframes(old, new, keys, case_insensitive)
