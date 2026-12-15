"""Unit tests for the BOOKING_ITEM_MEMBER_ATTR conversion: one test per gap in the analysis."""
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
import importlib.util

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql.types import (DateType, DecimalType, StringType, StructField,  # noqa: E402
                               StructType, TimestampType)

_spec = importlib.util.spec_from_file_location(
    "job", Path(__file__).with_name("job_booking_item_member_attr.py"))
job = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(job)

RUN = date(2026, 12, 15)
BOOKING_SCHEMA = StructType([StructField(n, t) for n, t in [
    ("BOOKING_ITEM_ID", StringType()), ("PNR", StringType()), ("MEMBER_ID", StringType()),
    ("FLIGHT_DATE", DateType()), ("ORIGIN", StringType()), ("DESTINATION", StringType()),
    ("CABIN", StringType()), ("FARE_AMOUNT", DecimalType(12, 2)), ("BOOKED_TS", TimestampType())]])
TIER_SCHEMA = StructType([StructField(n, t) for n, t in [
    ("MEMBER_ID", StringType()), ("TIER_CODE", StringType()),
    ("EFFECTIVE_DT", DateType()), ("LOAD_TS", TimestampType())]])


@pytest.fixture(scope="module")
def spark():
    s = SparkSession.builder.master("local[1]").appName("test-booking").getOrCreate()
    yield s
    s.stop()


def booking(bid, member, flight_date, origin="AMM", dest="DXB"):
    return (bid, "ABC123", member, flight_date, origin, dest, "Y", Decimal("100.00"),
            datetime(2026, 1, 1))


def run(spark, bookings, tiers):
    out = job.build(spark, {
        "booking_item": spark.createDataFrame(bookings, BOOKING_SCHEMA),
        "member_tier_hist": spark.createDataFrame(tiers, TIER_SCHEMA),
        "run_date": RUN,
    })
    return {r["BOOKING_ITEM_ID"]: r for r in out.collect()}


def test_member_id_join_is_case_insensitive(spark):
    rows = run(spark, [booking("B1", "M001", date(2026, 12, 1))],
               [("m001", "GOLD      ", date(2026, 1, 1), datetime(2026, 1, 1))])
    assert rows["B1"]["TIER_CODE"] == "GOLD"
    assert rows["B1"]["MEMBER_ID"] == "M001"          # the booking's own value is kept


def test_latest_tier_groups_member_regardless_of_case(spark):
    rows = run(spark, [booking("B1", "M001", date(2026, 12, 1))],
               [("m001", "SILVER", date(2025, 1, 1), datetime(2025, 1, 1)),
                ("M001", "GOLD", date(2026, 3, 1), datetime(2026, 3, 1))])
    assert rows["B1"]["TIER_CODE"] == "GOLD"


def test_char_padding_trimmed(spark):
    rows = run(spark, [booking("B1", "M001", date(2026, 12, 1), "AMM", "LHR")],
               [("M001", "SILVER    ", date(2026, 1, 1), datetime(2026, 1, 1))])
    assert rows["B1"]["TIER_CODE"] == "SILVER"
    assert rows["B1"]["ROUTE"] == "AMM-LHR"


def test_400_day_window_uses_run_date(spark):
    cutoff = date(2025, 11, 10)                         # 2026-12-15 minus 400 days
    rows = run(spark, [booking("IN", "M001", cutoff), booking("OUT", "M001", date(2025, 11, 9))], [])
    assert set(rows) == {"IN"}
    assert rows["IN"]["LOAD_DT"] == RUN


def test_tie_on_effective_date_broken_by_load_ts(spark):
    rows = run(spark, [booking("B1", "M002", date(2026, 6, 10))],
               [("M002", "BLUE", date(2026, 5, 1), datetime(2026, 5, 1)),
                ("M002", "SILVER", date(2026, 5, 1), datetime(2026, 5, 2))])
    assert rows["B1"]["TIER_CODE"] == "SILVER"


def test_left_join_keeps_bookings_without_member_or_tier(spark):
    rows = run(spark, [booking("NOMEMBER", None, date(2026, 12, 1)),
                       booking("NOTIER", "M004", date(2026, 12, 1))], [])
    assert rows["NOMEMBER"]["TIER_CODE"] is None
    assert rows["NOTIER"]["TIER_CODE"] is None
