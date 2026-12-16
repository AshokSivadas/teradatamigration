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
