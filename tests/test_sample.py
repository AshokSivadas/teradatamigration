"""Tests on the sample: the scanner, the Teradata script's statement preparation, and proof
that reconciliation catches a wrong conversion."""
import importlib.util
import sys
from datetime import date
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from mig.scanner.estate import run  # noqa: E402


def scan(root, repo_name):
    """Every produced table's record, scanning one folder as one repository."""
    r = run({"repos": {repo_name: {"path": str(Path(root).resolve())}}}, Path("."), Path("."), Path("."), write=False)
    return [r["records"][t] for t in sorted(r["records"])]

TABLE = "DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR"


def test_scanner_finds_lineage_chain_and_teradata_traps():
    recs = {r["object_id"]: r for r in scan(ROOT / "sample/teradata", "accelerator-sample")}
    rec = recs[f"table:{TABLE}"]
    assert rec["producer"]["type"] == "bteq" and rec["level"] == 3
    assert rec["reads"] == ["table:ADS_DOMAIN.MEMBER_TIER_HIST", "table:DM_ORDER.BOOKING_ITEM"]
    insert = next(s for s in rec["statements"] if s.get("type") == "INSERT")
    assert (insert["start"], insert["end"]) == (13, 42)
    assert rec["runtime_edges"][0]["to"] == "airflow:dag_replicate_td_booking_item_member_attr"
    assert rec["schedule"]["waits"] == ["check_booking_item", "check_member_tier_hist"]
    assert rec["columns"]["TIER_CODE"] == {"type": "CHAR(10)", "casespecific": False}
    assert rec["source_columns"]["DM_ORDER.BOOKING_ITEM"]["MEMBER_ID"]["casespecific"] is False
    assert "MEMBER_ID" in rec["pii"]


def test_trial_script_prepares_bteq_for_the_driver():
    spec = importlib.util.spec_from_file_location("trial", ROOT / "scripts/run_on_teradata_trial.py")
    trial = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(trial)
    stmts = trial.executable_statements(ROOT / "sample/teradata/bteq/booking_item_member_attr.bteq",
                                        "2026-12-15")
    assert len(stmts) == 2                                     # DELETE and INSERT only
    assert stmts[0].startswith("DELETE")
    assert "CURRENT_DATE" not in stmts[1] and "DATE '2026-12-15'" in stmts[1]
    assert not any(s.lstrip().startswith(".") for s in stmts)


pyspark = pytest.importorskip("pyspark")


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    s = SparkSession.builder.master("local[1]").appName("test-sample").getOrCreate()
    yield s
    s.stop()


def _sample_frames(spark):
    spec = importlib.util.spec_from_file_location("run_sample", ROOT / "sample/run_sample.py")
    rs = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(rs)
    schemas, rows = rs.ddl_schemas(), rs.seed_rows()
    bk = spark.createDataFrame(rows["DM_ORDER.BOOKING_ITEM"], schemas["DM_ORDER.BOOKING_ITEM"])
    th = spark.createDataFrame(rows["ADS_DOMAIN.MEMBER_TIER_HIST"], schemas["ADS_DOMAIN.MEMBER_TIER_HIST"])
    import csv
    from decimal import Decimal
    from pyspark.sql.types import DateType, DecimalType
    target = schemas[TABLE]
    with (ROOT / "sample/expected_teradata_output.csv").open() as f:
        recs = [tuple(None if r[fl.name] == "" else
                      date.fromisoformat(r[fl.name]) if isinstance(fl.dataType, DateType) else
                      Decimal(r[fl.name]) if isinstance(fl.dataType, DecimalType) else r[fl.name]
                      for fl in target.fields) for r in csv.DictReader(f)]
    return rs, bk, th, spark.createDataFrame(recs, target)


def _reconcile(old, new):
    """Compare as mig reconcile does: Teradata facts (case, PII) from the fixture's discovery record."""
    import json
    from mig.reconcile import reconcile
    disc = json.loads((ROOT / "tests/fixtures/records/DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR/discovery.json").read_text())
    v = {"keys": ["BOOKING_ITEM_ID"], "ignore": [], "tolerances": {}, "segments": [], "scope": None}
    return reconcile(old, new, v, disc["columns"], disc["pii"])


def test_converted_job_matches_expected_teradata_output(spark):
    rs, bk, th, old = _sample_frames(spark)
    job = rs.load_job()
    new = job.build(spark, {"booking_item": bk, "member_tier_hist": th,
                            "run_date": date(2026, 12, 15)}).select(job.OUTPUT_COLUMNS)
    assert _reconcile(old, new)["clean"]


def test_reconciliation_catches_case_sensitive_join(spark):
    """A naive line-by-line translation joins MEMBER_ID case-sensitively: one booking loses its tier."""
    from pyspark.sql import Window, functions as F
    rs, bk, th, old = _sample_frames(spark)
    w = Window.partitionBy("MEMBER_ID").orderBy(F.col("EFFECTIVE_DT").desc(), F.col("LOAD_TS").desc())
    tier = th.withColumn("rn", F.row_number().over(w)).filter("rn = 1").select("MEMBER_ID", "TIER_CODE")
    naive = (bk.filter(F.col("FLIGHT_DATE") >= F.date_sub(F.lit(date(2026, 12, 15)), 400))
             .join(tier, "MEMBER_ID", "left")
             .select("BOOKING_ITEM_ID", "PNR", "MEMBER_ID", "FLIGHT_DATE",
                     F.concat(F.trim("ORIGIN"), F.lit("-"), F.trim("DESTINATION")).alias("ROUTE"),
                     "CABIN", "FARE_AMOUNT", "TIER_CODE", F.lit(date(2026, 12, 15)).alias("LOAD_DT")))
    r = _reconcile(old, naive)
    assert not r["clean"]
    assert r["columns_with_differences"] == {"TIER_CODE": 1}
