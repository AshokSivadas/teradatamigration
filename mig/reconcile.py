"""Compare the Teradata output with the PySpark output, row by row and column by column.

How the comparison runs comes from the approved validation file (keys, ignored columns, tolerances,
segments, scope). The Teradata facts come from discovery.json and cannot be switched off:
  * text is compared with trailing spaces trimmed (Teradata ignores them when it compares)
  * NOT CASESPECIFIC columns are compared in lower case
  * PII columns are never printed: in samples their values are replaced by a short hash

A run is clean only when both sides have the same columns, rows and values, no key appears twice on
either side, every row falls in a segment (when segments are declared) and there was at least one row.
"""
from __future__ import annotations

import hashlib
from datetime import datetime, timezone

SAMPLE = 10


def mask(value) -> str | None:
    if value is None:
        return None
    return "#" + hashlib.sha256(str(value).encode("utf-8")).hexdigest()[:12]


def _prepare(df, columns_meta: dict, scope: str | None):
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType

    df = df.select([F.col(c).alias(c.upper()) for c in df.columns])
    if scope:
        df = df.filter(F.expr(scope))
    for field in df.schema.fields:
        if isinstance(field.dataType, StringType):
            col = F.rtrim(F.col(field.name))
            if (columns_meta.get(field.name) or {}).get("casespecific") is False:
                col = F.lower(col)
            df = df.withColumn(field.name, col)
    return df


def _show(row: dict, pii: set[str]) -> dict:
    return {k: (mask(v) if k in pii else (v if v is None else str(v))) for k, v in row.items()}


def reconcile(old, new, v: dict, columns_meta: dict, pii: list[str], scope: str | None = None) -> dict:
    """old = Teradata export, new = PySpark output (Spark DataFrames). v = the validation file."""
    from pyspark.sql import functions as F

    meta = {c.upper(): m for c, m in columns_meta.items()}
    pii_u = {c.upper() for c in pii}
    keys = [k.upper() for k in v["keys"]]
    ignored = {e["column"].upper() for e in v.get("ignore") or []}
    tol = {c.upper(): float(a) for c, a in (v.get("tolerances") or {}).items()}

    o = _prepare(old, meta, scope)
    n = _prepare(new, meta, scope)
    expected = set(meta)
    schema = {
        "only_in_teradata": sorted(set(o.columns) - set(n.columns)),
        "only_in_pyspark": sorted(set(n.columns) - set(o.columns)),
        "not_in_ddl": sorted((set(o.columns) | set(n.columns)) - expected),
    }
    common = [c for c in o.columns if c in n.columns]
    compared = [c for c in common if c not in keys and c not in ignored]
    o = o.select(common)
    n = n.select(common)

    def differs(c):
        a, b = F.col(f"o.{c}"), F.col(f"n.{c}")
        if c in tol:
            return (a.isNull() != b.isNull()) | (F.abs(a - b) > F.lit(tol[c]))
        return ~a.eqNullSafe(b)

    joined = o.alias("o").join(n.alias("n"), keys, "inner")
    flags = [F.when(differs(c), 1).otherwise(0).alias(f"__d_{c}") for c in compared]
    marked = joined.select(*[F.col(k) for k in keys], *flags,
                           *[F.col(f"o.{c}").alias(f"__o_{c}") for c in compared],
                           *[F.col(f"n.{c}").alias(f"__n_{c}") for c in compared]).cache()
    missing = o.join(n, keys, "left_anti").cache()
    extra = n.join(o, keys, "left_anti").cache()

    col_diffs = {}
    if compared:
        sums = marked.agg(*[F.sum(f"__d_{c}").alias(c) for c in compared]).first().asDict()
        col_diffs = {c: int(sums[c] or 0) for c in compared if sums[c]}

    def in_segment(s):
        col = s["column"].upper()
        prefix = s["prefix"].lower() if (meta.get(col) or {}).get("casespecific") is False else s["prefix"]
        return F.col(col).startswith(prefix)

    def seg_filter(df, s):
        return df.filter(in_segment(s))

    any_diff = F.greatest(F.lit(0), *[F.col(f"__d_{c}") for c in compared]) if compared else F.lit(0)
    segments = {}
    outside = {"teradata": 0, "pyspark": 0}
    segs = v.get("segments") or []
    if segs:
        def none_of(df):
            cond = in_segment(segs[0])
            for s in segs[1:]:
                cond = cond | in_segment(s)
            return df.filter(~cond)
        outside = {"teradata": none_of(o).count(), "pyspark": none_of(n).count()}
        for s in segs:
            segments[s["name"]] = {
                "prefix": s["prefix"],
                "rows_teradata": seg_filter(o, s).count(),
                "rows_pyspark": seg_filter(n, s).count(),
                "missing_in_pyspark": seg_filter(missing, s).count(),
                "extra_in_pyspark": seg_filter(extra, s).count(),
                "rows_with_differences": seg_filter(marked, s).filter(any_diff > 0).count(),
            }

    dup = {name: df.groupBy(keys).count().filter("count > 1").count() for name, df in
           (("teradata", o), ("pyspark", n))}
    counts = {"teradata": o.count(), "pyspark": n.count()}
    missing_count, extra_count = missing.count(), extra.count()

    samples = {
        "missing_in_pyspark": [_show({k: r[k] for k in keys}, pii_u) for r in missing.limit(SAMPLE).collect()],
        "extra_in_pyspark": [_show({k: r[k] for k in keys}, pii_u) for r in extra.limit(SAMPLE).collect()],
        "differences": [],
    }
    for c in col_diffs:
        for r in marked.filter(F.col(f"__d_{c}") == 1).limit(3).collect():
            key = _show({k: r[k] for k in keys}, pii_u)
            show = (lambda x: mask(x)) if c in pii_u else (lambda x: None if x is None else str(x))
            samples["differences"].append({"key": key, "column": c, "teradata": show(r[f"__o_{c}"]),
                                           "pyspark": show(r[f"__n_{c}"])})

    reasons = []
    if any(schema.values()):
        reasons.append("the columns differ")
    if counts["teradata"] == 0 and counts["pyspark"] == 0:
        reasons.append("no rows on either side: an empty comparison proves nothing")
    if missing_count:
        reasons.append(f"{missing_count} Teradata row(s) missing in PySpark")
    if extra_count:
        reasons.append(f"{extra_count} extra row(s) in PySpark")
    if col_diffs:
        reasons.append("values differ in " + ", ".join(f"{c} ({k})" for c, k in col_diffs.items()))
    for side, k in dup.items():
        if k:
            reasons.append(f"{k} key(s) appear more than once in {side}")
    for side, k in outside.items():
        if k:
            reasons.append(f"{k} {side} row(s) fall in no segment")
    for df in (marked, missing, extra):
        df.unpersist()

    return {
        "run_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "clean": not reasons,
        "reasons": reasons,
        "rows": counts,
        "missing_in_pyspark": missing_count,
        "extra_in_pyspark": extra_count,
        "duplicate_keys": dup,
        "columns_compared": compared,
        "columns_ignored": sorted(ignored),
        "columns_with_differences": col_diffs,
        "schema_differences": schema,
        "segments": segments,
        "rows_outside_segments": outside if segs else None,
        "samples": samples,
        "pii_masked": sorted(pii_u),
    }
