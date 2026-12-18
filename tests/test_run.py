"""mig load-inputs and mig run: the PySpark side of the parallel run, locally and on AWS Glue (faked)."""
import json
import shutil
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from mig import aws  # noqa: E402
from mig.cli import main  # noqa: E402
from test_flow import TABLE, _approved, refused, write_conversion, write_review, ws  # noqa: E402,F401

REPO = Path(__file__).resolve().parent.parent

JOB = '''TARGET = "DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR"
READS = ["DM_ORDER.BOOKING_ITEM", "ADS_DOMAIN.MEMBER_TIER_HIST"]
OUTPUT_COLUMNS = {cols!r}
WRITE_MODE = {mode!r}

from pyspark.sql import Window
from pyspark.sql import functions as F


def build(inputs, params):
    key = lambda c: F.lower(F.rtrim(F.col(c)))
    w = Window.partitionBy(key("MEMBER_ID")).orderBy(F.col("EFFECTIVE_DT").desc(), F.col("LOAD_TS").desc())
    tiers = (inputs["ADS_DOMAIN.MEMBER_TIER_HIST"].withColumn("rn", F.row_number().over(w)).filter("rn = 1")
             .select(key("MEMBER_ID").alias("k"), F.rtrim("TIER_CODE").alias("TIER_CODE")))
    b = inputs["DM_ORDER.BOOKING_ITEM"].filter(F.col("FLIGHT_DATE") == F.date_sub(F.lit(params["run_date"]), 1))
    return (b.withColumn("k", key("MEMBER_ID")).join(tiers, "k", "left").select(
        "BOOKING_ITEM_ID", F.rtrim("PNR").alias("PNR"), "MEMBER_ID", "FLIGHT_DATE",
        F.concat(F.trim("ORIGIN"), F.lit("-"), F.trim("DESTINATION")).alias("ROUTE"), F.rtrim("CABIN").alias("CABIN"),
        "FARE_AMOUNT", "TIER_CODE", F.lit(params["run_date"]).alias("LOAD_DT")))


def main(argv=None):
    pass
'''


def _reviewed_with_real_job(ws, mode="append"):
    task = _approved(ws)
    out = write_conversion(ws)
    (out / "job_booking_item_member_attr.py").write_text(
        JOB.format(cols=task["jobs"][0]["output_columns"], mode=mode))
    main(["record-conversion", TABLE])
    main(["review", TABLE])
    write_review(ws)
    main(["check-review", TABLE])
    main(["record-review", TABLE, "--as", "an.engineer"])
    return out


def _inputs(ws, tmp_path):
    for t in ("DM_ORDER.BOOKING_ITEM", "ADS_DOMAIN.MEMBER_TIER_HIST"):
        shutil.copytree(REPO / "records" / t, ws["work"] / "records" / t)
    src = tmp_path / "inputs"
    src.mkdir()
    (src / "DM_ORDER.BOOKING_ITEM.csv").write_text(
        "BOOKING_ITEM_ID,PNR,MEMBER_ID,FLIGHT_DATE,ORIGIN,DESTINATION,CABIN,FARE_AMOUNT,BOOKED_TS\n"
        "BI1,PNR1,M1,2026-12-01,AMM,DXB,Y,10.00,2026-11-01 10:00:00\n"
        "BI2,PNR2,m2,2026-12-01,DXB,AMM,Y,20.00,2026-11-01 10:00:00\n"
        "BI3,PNR3,M1,2026-12-02,AMM,CAI,J,30.00,2026-11-01 10:00:00\n")
    (src / "ADS_DOMAIN.MEMBER_TIER_HIST.csv").write_text(
        "MEMBER_ID,TIER_CODE,EFFECTIVE_DT,LOAD_TS\n"
        "M2,GOLD      ,2026-01-01,2026-01-01 00:00:00\n")
    return src


def snapshot_rows(ws, day):
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
    return {r["BOOKING_ITEM_ID"]: r for r in
            spark.read.parquet(str(ws["work"] / "runs/shadow" / TABLE / day)).collect()}


def test_run_builds_each_date_from_the_previous_snapshot(ws, tmp_path, capsys):
    _reviewed_with_real_job(ws, mode="append")
    main(["load-inputs", "--from", str(_inputs(ws, tmp_path))])
    capsys.readouterr()
    main(["run", TABLE, "--run-date", "2026-12-02"])
    out = capsys.readouterr().out
    assert "booking_item_member_attr: 2 row(s)" in out and "after the run: 2 row(s)" in out
    rows = snapshot_rows(ws, "2026-12-02")
    assert rows["BI2"]["TIER_CODE"] == "GOLD"                  # m2 joins M2, padding trimmed
    main(["run", TABLE, "--run-date", "2026-12-03"])
    assert set(snapshot_rows(ws, "2026-12-03")) == {"BI1", "BI2", "BI3"}
    main(["run", TABLE, "--run-date", "2026-12-03"])            # a re-run does not stack rows twice
    assert len(snapshot_rows(ws, "2026-12-03")) == 3
    assert "mig reconcile" in capsys.readouterr().out


def test_run_refuses_unreviewed_or_changed_code(ws, tmp_path, capsys):
    out = _reviewed_with_real_job(ws)
    job = out / "job_booking_item_member_attr.py"
    job.write_text(job.read_text() + "\n# edited after review\n")
    assert refused(["run", TABLE, "--run-date", "2026-12-02"])
    assert "changed after record-conversion" in capsys.readouterr().err


def test_load_inputs_needs_the_tables_scan_record(ws, tmp_path, capsys):
    src = tmp_path / "in"
    src.mkdir()
    (src / "X.UNKNOWN.csv").write_text("A\n1\n")
    assert refused(["load-inputs", "--from", str(src)])
    assert "no scan record" in capsys.readouterr().err


def test_aws_settings_must_be_filled_in():
    with pytest.raises(aws.AwsError, match="bucket, iam_role_arn"):
        aws.settings({"aws": {"region": "ap-south-1", "bucket": "<the S3 bucket>", "prefix": "p",
                              "glue_job_name": "mig-runner"}})
    s = aws.settings({"aws": {"region": "r", "bucket": "b", "prefix": "/p/", "iam_role_arn": "arn:x",
                              "glue_job_name": "j"}})
    assert s["root"] == "s3://b/p" and s["glue_version"] == "5.0"


class FakeS3:
    def __init__(self, store):
        self.store, self.uploads, self.puts = store, [], []

    def upload_file(self, local, bucket, key):
        self.uploads.append(key)

    def put_object(self, Bucket, Key, Body):
        self.puts.append((Key, len(Body)))

    def get_paginator(self, name):
        store = self.store

        class P:
            def paginate(self, Bucket, Prefix):
                return [{"Contents": [{"Key": k} for k in store if k.startswith(Prefix)]}]
        return P()

    def download_file(self, bucket, key, dest):
        Path(dest).write_text(self.store[key])


class FakeGlue:
    class exceptions:
        class EntityNotFoundException(Exception):
            pass

    def __init__(self, states):
        self.states, self.created, self.args = list(states), None, None

    def get_job(self, JobName):
        raise self.exceptions.EntityNotFoundException()

    def create_job(self, Name, **spec):
        self.created = (Name, spec)

    def start_job_run(self, JobName, Arguments):
        self.args = Arguments
        return {"JobRunId": "jr_1"}

    def get_job_run(self, JobName, RunId):
        state = self.states.pop(0)
        return {"JobRun": {"JobRunState": state, "ErrorMessage": "boom"}}


def test_run_on_glue_uploads_creates_starts_waits_and_downloads(tmp_path):
    cfg = aws.settings({"aws": {"region": "r", "bucket": "b", "prefix": "mig", "iam_role_arn": "arn:aws:iam::1:role/p",
                                "glue_job_name": "mig-runner"}})
    job = tmp_path / "job_points_ledger_partner_txn.py"
    job.write_text("x = 1\n")
    s3 = FakeS3({"mig/shadow/T.X/2026-12-16/part-0.parquet": "data", "mig/shadow/T.X/2026-12-16/_SUCCESS": ""})
    glue = FakeGlue(["RUNNING", "SUCCEEDED"])
    r = aws.run_on_glue(cfg, "T.X", [job], "2026-12-16", {"batch_id": 101}, {"A": {"type": "INT"}},
                        tmp_path / "runner.py", tmp_path / "runs", s3=s3, glue=glue, sleep=lambda s: None)
    assert s3.uploads == ["mig/code/runner.py"] and s3.puts[0][0] == "mig/code/T.X/jobs.zip"
    assert glue.created[1]["Role"] == "arn:aws:iam::1:role/p"
    assert glue.created[1]["Command"]["ScriptLocation"] == "s3://b/mig/code/runner.py"
    assert glue.args["--jobs"] == "job_points_ledger_partner_txn" and json.loads(glue.args["--params"]) == {"batch_id": 101}
    assert glue.args["--root"] == "s3://b/mig" and glue.args["--run-date"] == "2026-12-16"
    assert (tmp_path / "runs/shadow/T.X/2026-12-16/part-0.parquet").read_text() == "data"
    assert r["glue_run_id"] == "jr_1"


def test_a_failed_glue_run_is_reported(tmp_path):
    cfg = aws.settings({"aws": {"region": "r", "bucket": "b", "prefix": "mig", "iam_role_arn": "arn:x",
                                "glue_job_name": "mig-runner"}})
    with pytest.raises(aws.AwsError, match="jr_1 FAILED: boom"):
        aws.run_on_glue(cfg, "T.X", [], "2026-12-16", {}, {}, tmp_path / "runner.py", tmp_path / "runs",
                        s3=FakeS3({}), glue=FakeGlue(["FAILED"]), sleep=lambda s: None)
