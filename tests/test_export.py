"""Teradata export, played with sqlite3 (any DB-API connection works the same way)."""
import datetime as dt
import json
import sqlite3

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

from mig import export  # noqa: E402

COLUMNS = {"LEDGER_ID": {"type": "VARCHAR(40)"}, "POINTS": {"type": "INTEGER"},
           "AMOUNT": {"type": "DECIMAL(12,2)"}, "TXN_DATE": {"type": "DATE"}}


@pytest.fixture(scope="module")
def spark():
    s = SparkSession.builder.master("local[1]").appName("test").getOrCreate()
    yield s
    s.stop()


@pytest.fixture()
def conn():
    c = sqlite3.connect(":memory:")
    c.execute("CREATE TABLE LEDGER (LEDGER_ID TEXT, POINTS INTEGER, AMOUNT TEXT, TXN_DATE DATE)")
    from decimal import Decimal
    c.executemany("INSERT INTO LEDGER VALUES (?, ?, ?, ?)",
                  [(f"FLT-{i}", i, str(Decimal("1.50") * i), f"2026-12-0{1 + i % 2}") for i in range(7)])
    return c


def test_export_writes_typed_parquet_and_a_manifest(conn, spark, tmp_path, monkeypatch):
    monkeypatch.setattr(export, "BATCH", 3)          # several batches
    import decimal
    conn.row_factory = lambda cur, r: (r[0], r[1], decimal.Decimal(r[2]), dt.date.fromisoformat(r[3]))
    out = tmp_path / "x"
    m = export.export(conn, "LEDGER", COLUMNS, "TXN_DATE = '2026-12-02'", "2026-12-02", out, spark)
    assert m["row_count"] == 3 and m["query"].endswith("WHERE TXN_DATE = '2026-12-02'")
    df = spark.read.parquet(str(out))
    assert df.count() == 3
    assert dict(df.dtypes) == {"LEDGER_ID": "string", "POINTS": "int", "AMOUNT": "decimal(12,2)",
                               "TXN_DATE": "date"}
    assert json.loads((out / "_export_manifest.json").read_text())["row_count"] == 3


def test_export_never_overwrites(conn, spark, tmp_path):
    out = tmp_path / "x"
    out.mkdir()
    (out / "old.parquet").write_text("x")
    with pytest.raises(export.ExportError, match="never overwritten"):
        export.export(conn, "LEDGER", {"LEDGER_ID": {"type": "VARCHAR(40)"}}, None, "2026-12-01", out, spark)


def test_credentials_only_from_the_environment(monkeypatch):
    for k in export.ENV:
        monkeypatch.delenv(k, raising=False)
    with pytest.raises(export.ExportError, match="TD_HOST, TD_USER, TD_PASSWORD"):
        export.connect_from_env()
