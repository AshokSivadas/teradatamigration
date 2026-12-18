"""Run the converted jobs on AWS: an AWS Glue job, under the IAM role of your SageMaker Unified Studio
project. Settings come from the `aws:` section of config.yaml; credentials come from the usual AWS
sources (profile, SSO, environment), never from config.yaml.

What `mig run --on aws` does:
  1. uploads mig/runner.py (the Glue script) and a zip of the table's job modules to S3
  2. creates the Glue job if it does not exist, or updates it
  3. starts a run with the table, run date and parameters, and waits for it to finish
  4. downloads the run's shadow snapshot to runs/shadow/<TABLE>/<date>/ for `mig reconcile`
"""
from __future__ import annotations

import io
import time
import zipfile
from pathlib import Path

REQUIRED = ("region", "bucket", "prefix", "iam_role_arn", "glue_job_name")
TERMINAL = {"SUCCEEDED", "FAILED", "STOPPED", "TIMEOUT", "ERROR", "EXPIRED"}


class AwsError(Exception):
    pass


def settings(config: dict) -> dict:
    aws = dict(config.get("aws") or {})
    missing = [k for k in REQUIRED if not aws.get(k) or str(aws.get(k)).startswith("<")]
    if missing:
        raise AwsError("fill in config.yaml under aws: " + ", ".join(missing))
    aws.setdefault("glue_version", "5.0")
    aws.setdefault("worker_type", "G.1X")
    aws.setdefault("number_of_workers", 2)
    aws.setdefault("poll_seconds", 15)
    aws["prefix"] = aws["prefix"].strip("/")
    aws["root"] = f"s3://{aws['bucket']}/{aws['prefix']}"
    return aws


def clients(aws: dict):
    try:
        import boto3
    except ImportError as e:
        raise AwsError("pip install boto3") from e
    session = boto3.Session(profile_name=aws.get("profile"), region_name=aws["region"])
    return session.client("s3"), session.client("glue")


def upload_dir(s3, local: Path, bucket: str, key_prefix: str) -> int:
    n = 0
    for f in sorted(local.rglob("*")):
        if f.is_file():
            s3.upload_file(str(f), bucket, f"{key_prefix}/{f.relative_to(local).as_posix()}")
            n += 1
    return n


def download_prefix(s3, bucket: str, key_prefix: str, local: Path) -> int:
    n = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=key_prefix + "/"):
        for o in page.get("Contents", []):
            dest = local / o["Key"][len(key_prefix) + 1:]
            dest.parent.mkdir(parents=True, exist_ok=True)
            s3.download_file(bucket, o["Key"], str(dest))
            n += 1
    if n == 0:
        raise AwsError(f"nothing under s3://{bucket}/{key_prefix}/")
    return n


def package_jobs(job_files: list[Path]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        for f in job_files:
            z.write(f, f.name)
    return buf.getvalue()


def ensure_job(glue, aws: dict, script_uri: str) -> None:
    spec = {
        "Role": aws["iam_role_arn"],
        "Command": {"Name": "glueetl", "ScriptLocation": script_uri, "PythonVersion": "3"},
        "GlueVersion": str(aws["glue_version"]),
        "WorkerType": aws["worker_type"],
        "NumberOfWorkers": int(aws["number_of_workers"]),
        "Description": "Teradata migration accelerator: runs converted jobs (mig run --on aws)",
    }
    try:
        glue.get_job(JobName=aws["glue_job_name"])
        glue.update_job(JobName=aws["glue_job_name"], JobUpdate=spec)
    except glue.exceptions.EntityNotFoundException:
        glue.create_job(Name=aws["glue_job_name"], **spec)


def run_on_glue(aws: dict, target: str, job_files: list[Path], run_date: str, params: dict,
                target_columns: dict, runner_file: Path, local_runs: Path, s3=None, glue=None,
                sleep=time.sleep) -> dict:
    import json

    if s3 is None or glue is None:
        s3, glue = clients(aws)
    bucket, prefix = aws["bucket"], aws["prefix"]
    code = f"{prefix}/code/{target}"
    s3.upload_file(str(runner_file), bucket, f"{prefix}/code/runner.py")
    s3.put_object(Bucket=bucket, Key=f"{code}/jobs.zip", Body=package_jobs(job_files))
    ensure_job(glue, aws, f"s3://{bucket}/{prefix}/code/runner.py")
    run_id = glue.start_job_run(JobName=aws["glue_job_name"], Arguments={
        "--extra-py-files": f"s3://{bucket}/{code}/jobs.zip",
        "--root": aws["root"],
        "--target": target,
        "--jobs": ",".join(f.stem for f in job_files),
        "--run-date": run_date,
        "--params": json.dumps(params),
        "--target-columns": json.dumps(target_columns),
    })["JobRunId"]
    while True:
        jr = glue.get_job_run(JobName=aws["glue_job_name"], RunId=run_id)["JobRun"]
        if jr["JobRunState"] in TERMINAL:
            break
        sleep(int(aws["poll_seconds"]))
    if jr["JobRunState"] != "SUCCEEDED":
        raise AwsError(f"Glue run {run_id} {jr['JobRunState']}: {jr.get('ErrorMessage', 'see the Glue console')}")
    local = local_runs / "shadow" / target / run_date
    download_prefix(s3, bucket, f"{prefix}/shadow/{target}/{run_date}", local)
    return {"glue_run_id": run_id, "state": jr["JobRunState"], "snapshot": str(local),
            "s3_snapshot": f"{aws['root']}/shadow/{target}/{run_date}"}
