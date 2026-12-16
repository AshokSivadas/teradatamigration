"""Column mapping: every target column traced to its source columns, with rule, steps and context."""
import csv
from pathlib import Path

from mig.scanner.estate import run

ROOT = Path(__file__).resolve().parent.parent
SAMPLE = ROOT / "sample/teradata"


def _recs(tmp_path, path=SAMPLE):
    return run({"repos": {"src": {"path": str(path)}}}, tmp_path, tmp_path / "estate", tmp_path / "records")


def _cols(rec):
    return {r["target_column"]: r for r in rec["mapping"]["columns"]}


def test_bteq_mapping(tmp_path):
    rec = _recs(tmp_path)["records"]["DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR"]
    c = _cols(rec)
    assert c["BOOKING_ITEM_ID"]["kind"] == "direct"
    assert c["ROUTE"]["kind"] == "derived"
    assert set(c["ROUTE"]["sources"]) == {"DM_ORDER.BOOKING_ITEM.ORIGIN", "DM_ORDER.BOOKING_ITEM.DESTINATION"}
    assert c["TIER_CODE"]["sources"] == ["ADS_DOMAIN.MEMBER_TIER_HIST.TIER_CODE"]
    assert any("QUALIFY ROW_NUMBER()" in x for x in c["TIER_CODE"]["context"])     # latest tier per member
    assert c["LOAD_DT"]["kind"] == "system" and c["LOAD_DT"]["rule"] == "CURRENT_DATE"
    ctx = rec["mapping"]["table_context"]
    assert any(x.startswith("LEFT JOIN") and "MEMBER_ID" in x for x in ctx)
    assert any("FLIGHT_DATE >= CURRENT_DATE - 400" in x for x in ctx)


def test_procedure_mapping_through_volatile_tables(tmp_path):
    rec = _recs(tmp_path)["records"]["DM_ORDER.BOOKING_ITEM"]
    c = _cols(rec)
    fare = c["FARE_AMOUNT"]
    assert fare["kind"] == "derived" and fare["rule"].startswith("CASE WHEN")
    assert set(fare["sources"]) == {"LANDING.BOOKING_ITEM_RAW.FARE_AMOUNT", "LANDING.BOOKING_ITEM_RAW.CURRENCY_CODE",
                                    "REF.FX_RATE.RATE_TO_BASE"}
    assert "via VT_BOOKING_FX.FARE_AMOUNT" in fare["steps"]
    assert c["PNR"]["rule"] == "UPPER(c.PNR)"
    assert c["BOOKING_ITEM_ID"]["context"] == ["MERGE insert"]
    assert c["MEMBER_ID"]["context"] == ["MERGE update and insert"]
    ctx = rec["mapping"]["table_context"]
    assert any("VT_BOOKING_CLEAN: QUALIFY" in x for x in ctx)                  # dedup applies to every column
    assert any("VT_FX_LATEST: QUALIFY" in x for x in ctx)                      # latest FX rate
    assert any(x.startswith("DELETE at lines 229-230") and "cursor" in x for x in ctx)
    assert not any(r["kind"] in ("unresolved", "not_loaded") for r in c.values())


def test_informatica_mapping_from_port_connectors(tmp_path):
    recs = _recs(tmp_path)["records"]
    tier = _cols(recs["LANDING.MEMBER_TIER_RAW"])
    assert tier["MEMBER_ID"]["sources"] == ["external:oracle:LOYALTY.MEMBER_TIER.MEMBER_NO"]
    assert tier["MEMBER_ID"]["rule"] == "LTRIM(RTRIM(MEMBER_NO))"
    assert tier["SOURCE_UPDATED_TS"]["kind"] == "direct"
    assert tier["BATCH_ID"]["kind"] == "system" and tier["BATCH_ID"]["rule"] == "$$BATCH_ID"
    assert any("SQL override" in x for x in recs["LANDING.MEMBER_TIER_RAW"]["mapping"]["table_context"])
    bk = recs["LANDING.BOOKING_ITEM_RAW"]
    assert any("filter UPPER(LTRIM(RTRIM(IS_TEST_BOOKING))) != 'Y'" in x for x in bk["mapping"]["table_context"])
    assert any("router group ACTIVE" in x for x in bk["mapping"]["table_context"])
    assert _cols(bk)["FLIGHT_DATE"]["rule"].startswith("IIF(IS_DATE(FLIGHT_DATE")


def test_unresolved_and_not_loaded_are_listed_not_guessed(tmp_path):
    repo = tmp_path / "repo"
    (repo / "ddl").mkdir(parents=True); (repo / "bteq").mkdir()
    (repo / "ddl/t.sql").write_text("CREATE TABLE S.A (X INTEGER, Y INTEGER);\nCREATE TABLE S.B (X INTEGER, Y INTEGER, Z INTEGER);\n")
    (repo / "bteq/a.bteq").write_text("INSERT INTO S.A SELECT * FROM S.SRC;\n")
    (repo / "bteq/b.bteq").write_text("INSERT INTO S.B (X, Y) SELECT s.X, s.Y + 1 FROM S.SRC s;\n")
    r = _recs(tmp_path / "out", repo)["records"]
    assert "mapping_unresolved" in r["S.A"]["flags"]
    assert _cols(r["S.A"])["*"]["kind"] == "unresolved"
    b = _cols(r["S.B"])
    assert b["Z"]["kind"] == "not_loaded" and "columns_not_loaded" in r["S.B"]["flags"]
    assert b["Y"]["kind"] == "derived" and b["Y"]["sources"] == ["S.SRC.Y"]


def test_mapping_csv_files_are_written(tmp_path):
    _recs(tmp_path)
    rows = list(csv.DictReader((tmp_path / "estate/mapping.csv").open()))
    assert {r["target_table"] for r in rows} >= {"DM_ORDER.BOOKING_ITEM", "LANDING.BOOKING_ITEM_RAW"}
    one = list(csv.DictReader((tmp_path / "records/DM_ORDER.BOOKING_ITEM/mapping.csv").open()))
    assert one[0]["target_column"] == "(table)" and len(one) == 10


def test_every_producer_of_a_table_is_mapped(tmp_path):
    rec = _recs(tmp_path)["records"]["DM_LOYALTY.POINTS_LEDGER"]
    ledger = [r for r in rec["mapping"]["columns"] if r["target_column"] == "LEDGER_ID"]
    assert {r["producer"] for r in ledger} == {"proc:DM_LOYALTY.SP_ACCRUE_FLIGHT_POINTS",
                                               "proc:DM_LOYALTY.SP_LOAD_POINTS_LEDGER"}
    assert {r["rule"] for r in ledger} == {"'FLT-' || b.BOOKING_ITEM_ID", "'PTX-' || t.TXN_ID"}
    assert all(c.startswith("[DM_LOYALTY.SP_") for c in rec["mapping"]["table_context"])
    assert "columns_not_loaded" not in rec["flags"]


def test_insert_rule_wins_over_update_and_aggregates_are_derived(tmp_path):
    recs = _recs(tmp_path)["records"]
    m = _cols(recs["ADS_DOMAIN.MEMBER"])
    assert m["VALID_TO"]["rule"] == "CAST('9999-12-31' AS DATE)"
    assert m["VALID_TO"]["steps"] == ["also set by UPDATE at lines 49-58: P_RUN_DATE - 1"]
    assert m["FULL_NAME"]["rule"] == "TRIM(r.FIRST_NAME) || ' ' || TRIM(r.LAST_NAME)"
    bal = _cols(recs["DM_LOYALTY.POINTS_BALANCE"])
    assert bal["POINTS_BALANCE"]["kind"] == "derived" and "SUM(l.POINTS)" in bal["POINTS_BALANCE"]["steps"][0]
    rr = _cols(recs["DM_MART.ROUTE_REVENUE_DAILY"])
    assert rr["BOOKINGS"]["kind"] == "derived" and rr["BOOKINGS"]["sources"] == ["DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR.*"]


def test_end_to_end_column_lineage(tmp_path):
    r = _recs(tmp_path)
    lin = [x for x in r["column_lineage"]["DM_MART.MEMBER_SEGMENT"] if x["target_column"] == "VALUE_BAND"]
    origins = {(x["origin"], x["origin_kind"]) for x in lin}
    assert ("external:file:BOOKING_EXTRACT.FARE_AMOUNT", "external") in origins
    assert ("REF.FX_RATE.RATE_TO_BASE", "no_producer") in origins
    fare = next(x for x in lin if x["origin"] == "external:file:BOOKING_EXTRACT.FARE_AMOUNT")
    assert fare["hops"] == 4 and fare["transformed"] == "Y"
    assert fare["path"].split(" <- ")[1].startswith("DM_MART.MEMBER_360.REVENUE_12M")
    # a column fed by two producers branches into both
    led = {x["origin"] for x in r["column_lineage"]["DM_LOYALTY.POINTS_LEDGER"] if x["target_column"] == "MEMBER_ID"}
    assert led == {"external:file:BOOKING_EXTRACT.MEMBER_ID", "external:oracle:LOYALTY.POINTS_TXN.MEMBER_NO"}
    rows = list(csv.DictReader((tmp_path / "estate/column_lineage.csv").open()))
    assert rows and (tmp_path / "records/DM_MART.MEMBER_SEGMENT/column_lineage.csv").exists()
