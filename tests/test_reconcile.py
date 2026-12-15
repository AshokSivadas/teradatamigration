"""Reconciliation tests (need PySpark and Java)."""
import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

from mig.reconcile import reconcile_dataframes  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = SparkSession.builder.master("local[1]").appName("test").getOrCreate()
    yield s
    s.stop()


def test_teradata_padding_and_case_are_not_differences(spark):
    old = spark.createDataFrame([("1", "m001", "GOLD      "), ("2", "M002", "SILVER    ")],
                                ["BOOKING_ITEM_ID", "MEMBER_ID", "TIER_CODE"])
    new = spark.createDataFrame([("1", "M001", "GOLD"), ("2", "m002", "SILVER")],
                                ["booking_item_id", "member_id", "tier_code"])
    r = reconcile_dataframes(old, new, ["BOOKING_ITEM_ID"], case_insensitive=["MEMBER_ID"])
    assert r["clean"], r


def test_real_differences_are_reported(spark):
    old = spark.createDataFrame([("1", "GOLD"), ("2", "SILVER"), ("3", "BRONZE")], ["ID", "TIER"])
    new = spark.createDataFrame([("1", "GOLD"), ("2", "GOLD"), ("4", "BRONZE")], ["ID", "TIER"])
    r = reconcile_dataframes(old, new, ["ID"])
    assert not r["clean"]
    assert r["missing_in_new"] == 1 and r["extra_in_new"] == 1
    assert r["columns_with_differences"] == {"TIER": 1}
