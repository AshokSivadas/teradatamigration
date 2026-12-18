"""Parallel run end to end: validation file, owner approval, export, reconcile, clean run dates.

The test plays the people (engineer, owner) and Teradata (an sqlite3 connection).
"""
import datetime as dt
import json
import sqlite3

import pytest
import yaml

pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

from mig import export  # noqa: E402
from mig.cli import main  # noqa: E402
from test_flow import TABLE, _converted, refused, stage, write_review, ws  # noqa: E402,F401

COLS = ["BOOKING_ITEM_ID", "PNR", "MEMBER_ID", "FLIGHT_DATE", "ROUTE", "CABIN", "FARE_AMOUNT",
        "TIER_CODE", "LOAD_DT"]


@pytest.fixture(scope="module")
def spark():
    s = SparkSession.builder.master("local[1]").appName("test").getOrCreate()
    yield s


def rows(day, fare="100.00", load_dt="2026-12-01"):
    from decimal import Decimal
    return [(f"BI{i}", "PNR00" + str(i), f"M{i}", dt.date.fromisoformat(day), "LHR-DEL", "Y",
             Decimal(fare), "GOLD      ", dt.date.fromisoformat(load_dt)) for i in range(3)]


def teradata(day_rows):
    c = sqlite3.connect(":memory:")
    c.execute("CREATE TABLE T (" + ", ".join(COLS) + ")")
    c.executemany("INSERT INTO T VALUES (" + ",".join("?" * len(COLS)) + ")",
                  [tuple(x if isinstance(x, str) else str(x) for x in r) for r in day_rows])

    class Conn:      # make the sqlite rows look like Teradata's typed rows
        def cursor(self):
            import re
            cur = c.cursor()
            outer = self

            class Cur:
                def execute(self, sql):
                    outer.sql = sql
                    sql = re.sub(r"FROM \S+", "FROM T", sql).replace("DATE '", "'")
                    cur.execute(sql)

                def fetchmany(self, n):
                    from decimal import Decimal
                    def typed(i, x):
                        if x is None:
                            return x
                        if i == 6:
                            return Decimal(x)
                        if i in (3, 8):
                            return dt.date.fromisoformat(str(x))
                        return x
                    return [tuple(typed(i, x) for i, x in enumerate(r)) for r in cur.fetchmany(n)]

                def close(self):
                    cur.close()
            return Cur()
    return Conn()


def pyspark_output(spark, path, day_rows):
    from pyspark.sql import types as T
    schema = T.StructType([T.StructField(c, t) for c, t in zip(COLS, [
        T.StringType(), T.StringType(), T.StringType(), T.DateType(), T.StringType(), T.StringType(),
        T.DecimalType(12, 2), T.StringType(), T.DateType()])])
    spark.createDataFrame([tuple(x.rstrip() if isinstance(x, str) else x for x in r) for r in day_rows],
                          schema).write.mode("overwrite").parquet(str(path))
    return str(path)


def vfile(ws):
    return ws["work"] / "records" / TABLE / "validation.yaml"


def _reviewed(ws):
    _converted(ws)
    write_review(ws)
    main(["check-review", TABLE])
    main(["record-review", TABLE, "--as", "an.engineer"])


def test_parallel_run_needs_an_approved_validation_file_and_clean_runs_on_different_dates(
        ws, spark, monkeypatch, capsys, tmp_path):
    _reviewed(ws)
    capsys.readouterr()

    # 1. Draft: LOAD_DT is set from the clock, so it is proposed as ignored; no key yet.
    main(["validation", TABLE])
    out = capsys.readouterr().out
    assert "Drafted" in out and "keys: name the column(s)" in out and "ACTION NEEDED - VALIDATION FILE" in out
    v = yaml.safe_load(vfile(ws).read_text())
    assert v["ignore"][0]["column"] == "LOAD_DT"
    assert refused(["reconcile", TABLE, "--run-date", "2026-12-01", "--new", "x"])

    # 2. The engineer names the key and a scope; now it waits on the owner.
    v["keys"] = ["BOOKING_ITEM_ID"]
    v["scope"] = "FLIGHT_DATE = DATE '{run_date}'"
    vfile(ws).write_text(yaml.safe_dump(v, sort_keys=False))
    main(["validation", TABLE])
    assert "ACTION NEEDED - VALIDATION APPROVAL: loyalty.owner" in capsys.readouterr().out
    assert refused(["export", TABLE, "--run-date", "2026-12-01"])                # not approved yet
    assert refused(["approve-validation", TABLE, "--as", "an.engineer"])         # not the owner
    main(["approve-validation", TABLE, "--as", "loyalty.owner", "--reason", "keys and LOAD_DT agreed"])
    assert "NEXT STEP (no human decision needed): run the next parallel-run" in capsys.readouterr().out

    def run(day, td_rows, new_rows):
        conn = teradata(td_rows)
        monkeypatch.setattr(export, "connect_from_env", lambda: conn)
        main(["export", TABLE, "--run-date", day])
        assert conn.sql.endswith(f"WHERE FLIGHT_DATE = DATE '{day}'")
        new = pyspark_output(spark, tmp_path / f"new-{day}", new_rows)
        main(["reconcile", TABLE, "--run-date", day, "--new", new])
        return capsys.readouterr().out

    # 3. Day 1 clean (LOAD_DT differs but is ignored; CHAR padding is not a difference).
    out = run("2026-12-01", rows("2026-12-01"), rows("2026-12-01", load_dt="2026-12-18"))
    assert "CLEAN" in out and "Clean run dates in a row: 1/2" in out and stage() == "in_parallel_run"
    assert refused(["export", TABLE, "--run-date", "2026-12-01"])                # never overwritten

    # 4. The same date again does not count twice.
    new = pyspark_output(spark, tmp_path / "again", rows("2026-12-01"))
    main(["reconcile", TABLE, "--run-date", "2026-12-01", "--new", new])
    assert "Clean run dates in a row: 1/2" in capsys.readouterr().out

    # 5. Day 2 with a wrong fare: differences, PII masked, the engineer investigates.
    out = run("2026-12-02", rows("2026-12-02"), rows("2026-12-02", fare="101.00"))
    assert "DIFFERENCES FOUND" in out and "FARE_AMOUNT (3)" in out
    assert "ACTION NEEDED - INVESTIGATE" in out
    runs = json.loads((ws["work"] / "output/pyspark" / TABLE / "reconciliation.json").read_text())
    assert "M1" not in json.dumps(runs[-1]["samples"]) and runs[-1]["pii_masked"] == ["MEMBER_ID", "PNR"]

    # 6. Two clean dates after the difference: reconciled, the owner decides the cutover.
    run("2026-12-03", rows("2026-12-03"), rows("2026-12-03"))
    out = run("2026-12-04", rows("2026-12-04"), rows("2026-12-04"))
    assert "Clean run dates in a row: 2/2" in out and stage() == "reconciled"
    assert "ACTION NEEDED - CUTOVER DECISION: loyalty.owner must decide the cutover with the business" in out

    # 7. No cutover yet: the parallel run goes on; a difference sends the table back.
    out = run("2026-12-05", rows("2026-12-05"), rows("2026-12-05"))
    assert "Clean run dates in a row: 3/2" in out and stage() == "reconciled"
    out = run("2026-12-06", rows("2026-12-06"), rows("2026-12-06", fare="1.00"))
    assert "DIFFERENCES FOUND" in out and stage() == "in_parallel_run"


def test_cutover_blockers_come_from_the_scan_records(tmp_path):
    from pathlib import Path
    from mig.pending import cutover_blockers
    from mig.state import State
    s = State(tmp_path / "state.db")
    records = Path(__file__).resolve().parent.parent / "records"
    b = cutover_blockers(s, records, "DM_LOYALTY.POINTS_LEDGER")
    assert b == ["shares its loading code with DM_LOYALTY.POINTS_BALANCE (not registered): cut over together",
                 "read by DM_LOYALTY.POINTS_BALANCE (not registered) still loaded in Teradata: needs a copy back"]


def test_a_changed_validation_file_needs_approval_again(ws, capsys):
    _reviewed(ws)
    main(["validation", TABLE])
    v = yaml.safe_load(vfile(ws).read_text())
    v["keys"] = ["BOOKING_ITEM_ID"]
    vfile(ws).write_text(yaml.safe_dump(v, sort_keys=False))
    main(["approve-validation", TABLE, "--as", "loyalty.owner"])
    v["tolerances"] = {"FARE_AMOUNT": 5}                                          # weakens the comparison
    vfile(ws).write_text(yaml.safe_dump(v, sort_keys=False))
    capsys.readouterr()
    main(["pending"])
    assert f"approve-validation {TABLE} --as loyalty.owner" in capsys.readouterr().out
    assert refused(["reconcile", TABLE, "--run-date", "2026-12-01", "--new", "x"])


def test_reconcile_refuses_an_export_that_does_not_match_its_manifest(ws, spark, monkeypatch, tmp_path):
    _reviewed(ws)
    main(["validation", TABLE])
    v = yaml.safe_load(vfile(ws).read_text())
    v["keys"] = ["BOOKING_ITEM_ID"]
    vfile(ws).write_text(yaml.safe_dump(v, sort_keys=False))
    main(["approve-validation", TABLE, "--as", "loyalty.owner"])
    conn = teradata(rows("2026-12-01"))
    monkeypatch.setattr(export, "connect_from_env", lambda: conn)
    main(["export", TABLE, "--run-date", "2026-12-01"])
    folder = ws["work"] / "exports" / TABLE / "2026-12-01" / "teradata"
    m = json.loads((folder / "_export_manifest.json").read_text())
    m["row_count"] = 99
    (folder / "_export_manifest.json").write_text(json.dumps(m))
    new = pyspark_output(spark, tmp_path / "n", rows("2026-12-01"))
    assert refused(["reconcile", TABLE, "--run-date", "2026-12-01", "--new", new])
    assert refused(["reconcile", TABLE, "--run-date", "2026-12-02", "--new", new])  # no export that day


def test_a_file_baseline_is_loaded_typed_and_marked_as_not_teradata(ws, spark, tmp_path, capsys):
    _reviewed(ws)
    main(["validation", TABLE])
    v = yaml.safe_load(vfile(ws).read_text())
    v["keys"] = ["BOOKING_ITEM_ID"]
    vfile(ws).write_text(yaml.safe_dump(v, sort_keys=False))
    main(["approve-validation", TABLE, "--as", "loyalty.owner"])
    csvf = tmp_path / "expected.csv"
    csvf.write_text(",".join(COLS) + "\n" + "\n".join(
        f"BI{i},PNR00{i},M{i},2026-12-01,LHR-DEL,Y,100.00,GOLD      ,2026-12-01" for i in range(3)) + "\n")
    capsys.readouterr()
    main(["export", TABLE, "--run-date", "2026-12-01", "--from-file", str(csvf)])
    assert "NOT a Teradata run" in capsys.readouterr().out
    new = pyspark_output(spark, tmp_path / "n", rows("2026-12-01"))
    main(["reconcile", TABLE, "--run-date", "2026-12-01", "--new", new])
    out = capsys.readouterr().out
    assert "CLEAN" in out and "a file, NOT a Teradata run" in out
    runs = json.loads((ws["work"] / "output/pyspark" / TABLE / "reconciliation.json").read_text())
    assert runs[-1]["baseline"] == "file"


def test_a_file_baseline_must_have_the_tables_columns_and_types(spark, tmp_path):
    from mig import export as ex
    cols = {"ID": {"type": "VARCHAR(5)"}, "N": {"type": "INTEGER"}}
    bad = tmp_path / "a.csv"
    bad.write_text("ID,X\n1,2\n")
    with pytest.raises(ex.ExportError, match="lacks column"):
        ex.from_file(bad, "T", cols, "2026-12-01", tmp_path / "o1", spark)
    bad.write_text("ID,N\n1,two\n")
    with pytest.raises(ex.ExportError, match="line 2"):
        ex.from_file(bad, "T", cols, "2026-12-01", tmp_path / "o2", spark)


def test_the_showcase_expected_ledger_loads_as_a_baseline(spark, tmp_path):
    from pathlib import Path
    from mig import export as ex
    root = Path(__file__).resolve().parent.parent
    disc = json.loads((root / "records/DM_LOYALTY.POINTS_LEDGER/discovery.json").read_text())
    m = ex.from_file(root / "showcase/points_ledger/expected/points_ledger_after_2026-12-19.csv",
                     "DM_LOYALTY.POINTS_LEDGER", disc["columns"], "2026-12-19", tmp_path / "o", spark)
    df = spark.read.parquet(str(tmp_path / "o"))
    assert m["row_count"] == 17 == df.count()
    assert df.filter("LEDGER_ID = 'FLT-BI1007'").first()["POINTS"] is None
