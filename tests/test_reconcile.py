"""Reconciliation tests (need PySpark and Java)."""
import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

from mig.reconcile import mask, reconcile  # noqa: E402

META = {"LEDGER_ID": {"type": "VARCHAR(40)", "casespecific": False},
        "MEMBER_ID": {"type": "VARCHAR(40)", "casespecific": False},
        "TIER": {"type": "CHAR(10)", "casespecific": False},
        "CODE": {"type": "VARCHAR(10)"},
        "POINTS": {"type": "INTEGER"},
        "LOAD_TS": {"type": "TIMESTAMP(0)"}}
COLS = ["LEDGER_ID", "MEMBER_ID", "TIER", "CODE", "POINTS", "LOAD_TS"]


def v(**k):
    base = {"keys": ["LEDGER_ID"], "ignore": [], "tolerances": {}, "segments": [], "scope": None}
    base.update(k)
    return base


@pytest.fixture(scope="module")
def spark():
    s = SparkSession.builder.master("local[1]").appName("test").getOrCreate()
    yield s
    s.stop()


def df(spark, rows, cols=COLS):
    return spark.createDataFrame(rows, cols)


def row(lid, member="M1", tier="GOLD", code="A", points=10, ts="t1"):
    return (lid, member, tier, code, points, ts)


def test_padding_and_not_casespecific_are_not_differences(spark):
    old = df(spark, [row("FLT-1", "m001", "GOLD      "), row("PTX-2", "M002", "SILVER    ")])
    new = df(spark, [row("flt-1", "M001", "gold"), row("PTX-2", "m002", "Silver")],
             [c.lower() for c in COLS])                      # column names in another case too
    r = reconcile(old, new, v(), META, [])
    assert r["clean"], r["reasons"]


def test_case_matters_for_a_casespecific_column(spark):
    r = reconcile(df(spark, [row("1", code="A")]), df(spark, [row("1", code="a")]), v(), META, [])
    assert not r["clean"] and r["columns_with_differences"] == {"CODE": 1}


def test_missing_extra_and_values_are_reported(spark):
    old = df(spark, [row("1"), row("2", tier="SILVER"), row("3")])
    new = df(spark, [row("1"), row("2", tier="GOLD"), row("4")])
    r = reconcile(old, new, v(), META, [])
    assert not r["clean"]
    assert (r["missing_in_pyspark"], r["extra_in_pyspark"]) == (1, 1)
    assert r["columns_with_differences"] == {"TIER": 1}
    assert r["samples"]["missing_in_pyspark"] == [{"LEDGER_ID": "3"}]


def test_ignored_columns_and_tolerances(spark):
    old = df(spark, [row("1", points=100, ts="t1")])
    new = df(spark, [row("1", points=101, ts="t2")])
    assert reconcile(old, new, v(), META, [])["columns_with_differences"] == {"POINTS": 1, "LOAD_TS": 1}
    r = reconcile(old, new, v(ignore=[{"column": "LOAD_TS", "reason": "clock"}], tolerances={"POINTS": 1}),
                  META, [])
    assert r["clean"] and r["columns_ignored"] == ["LOAD_TS"]
    r = reconcile(old, new, v(ignore=[{"column": "LOAD_TS", "reason": "clock"}], tolerances={"POINTS": 0}),
                  META, [])
    assert r["columns_with_differences"] == {"POINTS": 1}


def test_segments_are_counted_separately_and_rows_outside_them_fail(spark):
    segs = [{"name": "flight", "column": "LEDGER_ID", "prefix": "FLT-"},
            {"name": "partner", "column": "LEDGER_ID", "prefix": "PTX-"}]
    old = df(spark, [row("FLT-1"), row("FLT-2"), row("PTX-1", points=5)])
    new = df(spark, [row("flt-1"), row("PTX-1", points=6), row("XXX-9")])
    r = reconcile(old, new, v(segments=segs), META, [])
    assert r["segments"]["flight"] == {"prefix": "FLT-", "rows_teradata": 2, "rows_pyspark": 1,
                                       "missing_in_pyspark": 1, "extra_in_pyspark": 0,
                                       "rows_with_differences": 0}
    assert r["segments"]["partner"]["rows_with_differences"] == 1
    assert r["rows_outside_segments"] == {"teradata": 0, "pyspark": 1}
    assert "1 pyspark row(s) fall in no segment" in r["reasons"]


def test_duplicate_keys_and_empty_sides_are_not_clean(spark):
    r = reconcile(df(spark, [row("1")]), df(spark, [row("1"), row("1")]), v(), META, [])
    assert r["duplicate_keys"] == {"teradata": 0, "pyspark": 1} and not r["clean"]
    empty = spark.createDataFrame([], "LEDGER_ID string, MEMBER_ID string, TIER string, CODE string, "
                                      "POINTS long, LOAD_TS string")
    r = reconcile(empty, empty, v(), META, [])
    assert not r["clean"] and "empty comparison" in r["reasons"][0]


def test_pii_is_never_printed(spark):
    old = df(spark, [row("1", member="M-SECRET-1"), row("2", member="M-SECRET-2")])
    new = df(spark, [row("1", member="M-SECRET-X"), row("3", member="M-SECRET-3")])
    r = reconcile(old, new, v(keys=["MEMBER_ID", "LEDGER_ID"]), META, ["MEMBER_ID"])
    text = repr(r["samples"])
    assert "SECRET" not in text.upper()
    assert {"MEMBER_ID": mask("m-secret-2"), "LEDGER_ID": "2"} in r["samples"]["missing_in_pyspark"]


def test_schema_differences_fail(spark):
    new = spark.createDataFrame([("1", "M1", "GOLD", "A", 10, "t1", "x")], COLS + ["EXTRA"])
    r = reconcile(df(spark, [row("1")]), new, v(), META, [])
    assert r["schema_differences"]["only_in_pyspark"] == ["EXTRA"] and not r["clean"]


def test_scope_limits_both_sides(spark):
    old = df(spark, [row("1", points=1), row("2", points=2)])
    new = df(spark, [row("1", points=1), row("2", points=99)])
    assert reconcile(old, new, v(), META, [], scope="POINTS < 2")["clean"]
