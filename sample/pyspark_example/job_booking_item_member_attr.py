"""PySpark replacement for sample/teradata/bteq/booking_item_member_attr.bteq (lines 10-42).

Builds DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR: one row per booking item flown in the last
400 days, with the member's latest loyalty tier. Full refresh.

Teradata behaviours reproduced (rules skill numbers in brackets):
  * MEMBER_ID is NOT CASESPECIFIC: the join and the latest-tier window compare it
    case-insensitively and ignoring trailing spaces [1]
  * TIER_CODE is CHAR(10): trailing pad spaces are trimmed in the output [2]
  * CURRENT_DATE is replaced by the run_date parameter so runs are repeatable [4]
  * QUALIFY ROW_NUMBER() ... = 1 becomes a window plus filter, with the same ordering [8]
  * MEMBER_ID and PNR are personal data and are never printed or logged [15]
"""
from __future__ import annotations

import argparse
from datetime import date

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

OUTPUT_COLUMNS = ["BOOKING_ITEM_ID", "PNR", "MEMBER_ID", "FLIGHT_DATE", "ROUTE",
                  "CABIN", "FARE_AMOUNT", "TIER_CODE", "LOAD_DT"]


def _ci_key(col: str):
    """Teradata NOT CASESPECIFIC comparison key: case-insensitive, trailing spaces ignored."""
    return F.lower(F.rtrim(F.col(col)))


def build(spark: SparkSession, params: dict) -> DataFrame:
    """params: booking_item (DataFrame), member_tier_hist (DataFrame), run_date (date)."""
    run_date: date = params["run_date"]
    booking = params["booking_item"]
    tiers = params["member_tier_hist"]

    # Latest tier per member: QUALIFY ROW_NUMBER() OVER (PARTITION BY MEMBER_ID
    #   ORDER BY EFFECTIVE_DT DESC, LOAD_TS DESC) = 1   (bteq lines 36-38)
    w = Window.partitionBy(_ci_key("MEMBER_ID")).orderBy(F.col("EFFECTIVE_DT").desc(),
                                                         F.col("LOAD_TS").desc())
    latest_tier = (tiers
                   .withColumn("_rn", F.row_number().over(w))
                   .filter(F.col("_rn") == 1)
                   .select(_ci_key("MEMBER_ID").alias("_member_key"),
                           F.rtrim(F.col("TIER_CODE")).alias("TIER_CODE")))

    cutoff = F.date_sub(F.lit(run_date), 400)            # CURRENT_DATE - 400 (line 42)
    b = booking.filter(F.col("FLIGHT_DATE") >= cutoff).withColumn("_member_key", _ci_key("MEMBER_ID"))

    # LEFT JOIN ... ON b.MEMBER_ID = t.MEMBER_ID (line 40); a NULL key matches nothing
    joined = b.join(latest_tier, on="_member_key", how="left")

    return joined.select(
        F.col("BOOKING_ITEM_ID"),
        F.rtrim(F.col("PNR")).alias("PNR"),
        F.col("MEMBER_ID"),
        F.col("FLIGHT_DATE"),
        F.concat(F.trim(F.col("ORIGIN")), F.lit("-"), F.trim(F.col("DESTINATION"))).alias("ROUTE"),
        F.rtrim(F.col("CABIN")).alias("CABIN"),
        F.col("FARE_AMOUNT").cast("decimal(12,2)").alias("FARE_AMOUNT"),
        F.col("TIER_CODE"),
        F.lit(run_date).cast("date").alias("LOAD_DT"),
    )


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description="Build DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR")
    ap.add_argument("--booking-item", required=True, help="path or table of DM_ORDER.BOOKING_ITEM")
    ap.add_argument("--member-tier-hist", required=True, help="path or table of ADS_DOMAIN.MEMBER_TIER_HIST")
    ap.add_argument("--target", required=True, help="output path, or the shadow table during the parallel run")
    ap.add_argument("--run-date", required=True, type=date.fromisoformat)
    ap.add_argument("--format", default="parquet", help="parquet locally, iceberg on AWS")
    a = ap.parse_args(argv)
    spark = SparkSession.builder.appName("booking_item_member_attr").getOrCreate()
    result = build(spark, {
        "booking_item": spark.read.format(a.format).load(a.booking_item),
        "member_tier_hist": spark.read.format(a.format).load(a.member_tier_hist),
        "run_date": a.run_date,
    })
    result.select(OUTPUT_COLUMNS).write.format(a.format).mode("overwrite").save(a.target)
    print(f"Wrote {result.count()} rows to {a.target}")   # counts only: no personal data in logs


if __name__ == "__main__":
    main()
