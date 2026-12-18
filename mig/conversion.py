"""The convert step: the task the converter works from, and the checks record-conversion applies.

The converter builds what was approved, not its own reading of the code:
  - one PySpark job per job name in the approved analysis
  - every mapped column produced by the job that owns its producer
  - every gap and flag decision covered by a named test, or explained
  - only the tables discovery found are read
and record-conversion runs the tests and fingerprints the files, so review sees exactly this code.

Job module contract (checked from the source, without importing it):
  TARGET = "SCHEMA.TABLE"
  READS = ["SCHEMA.T", ...]            # every table the job reads (the target too, if it reads it)
  OUTPUT_COLUMNS = ["COL", ...]        # columns the job writes, in target order
  WRITE_MODE = "append" | "overwrite" | "merge" | "overwrite_partitions"
  def build(inputs: dict, params: dict) -> DataFrame   # pure: input DataFrames by table name
  def main(argv=None) -> None                          # reads READS, calls build, writes TARGET
"""
from __future__ import annotations

import ast
import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path

WRITE_MODES = {"append", "overwrite", "merge", "overwrite_partitions"}
CONSTANTS = ("TARGET", "READS", "OUTPUT_COLUMNS", "WRITE_MODE")


def jobs_from_analysis(a: dict) -> dict[str, list[str]]:
    """{job name: [producer ids]} for producers the analysis converts."""
    jobs: dict[str, list[str]] = {}
    for p in a["producers"]:
        if p["action"] in ("convert", "merge_into_job"):
            jobs.setdefault(p["job"], []).append(p["producer"])
    return jobs


def items_to_cover(a: dict) -> list[dict]:
    items = [{"id": f"G{i}", "text": g} for i, g in enumerate(a.get("gaps", []), 1)]
    items += [{"id": f"F:{f['flag']}", "text": f["decision"]} for f in a.get("flag_decisions", [])]
    return items


def build_task(table: str, discovery: dict, analysis: dict, analysis_hash: str, out_dir: str,
               human_edited: bool) -> dict:
    jobs = jobs_from_analysis(analysis)
    rows = discovery["mapping"]["columns"]
    prod_info = {discovery["producer"]["id"]: {**discovery["producer"], "schedule": discovery.get("schedule", {})}}
    for p in discovery.get("other_producers", []):
        prod_info[p["id"]] = p
    task_jobs = []
    for job, producers in jobs.items():
        mine = [r for r in rows if r.get("producer") in producers and r["kind"] not in ("not_loaded", "unmapped")]
        task_jobs.append({
            "job": job,
            "files": {"job": f"{out_dir}/job_{job}.py", "tests": f"{out_dir}/test_{job}.py"},
            "producers": [{"id": p, "repo": prod_info.get(p, {}).get("repo"), "file": prod_info.get(p, {}).get("file"),
                           "chain": prod_info.get(p, {}).get("chain", []),
                           "schedule": prod_info.get(p, {}).get("schedule", {}),
                           "notes": next((x["notes"] for x in analysis["producers"] if x["producer"] == p), "")}
                          for p in producers],
            "output_columns": list(dict.fromkeys(r["target_column"] for r in mine)),
            "mapping": [{k: r.get(k) for k in ("target_column", "kind", "sources", "rule", "steps", "context",
                                               "producer", "start", "end")} for r in mine],
            "corrections": [r for r in analysis["mapping_review"]
                            if r["producer"] in producers and r["verdict"] == "corrected"],
        })
    return {
        "table": table,
        "analysis_hash": analysis_hash,
        "approach": analysis["approach"],
        "write_to": out_dir,
        "human_edited": human_edited,
        "target_columns": discovery.get("columns", {}),
        "pii": discovery.get("pii", []),
        "allowed_reads": sorted({r.removeprefix("table:") for r in discovery.get("reads", []) if r.startswith("table:")}
                                | {table}),
        "table_context": discovery["mapping"]["table_context"],
        "jobs": task_jobs,
        "items_to_cover": items_to_cover(analysis),
        "coverage_file": f"{out_dir}/coverage.json",
        "notes_file": f"{out_dir}/conversion_notes.md",
    }


# --------------------------------------------------------------------------- checks
def module_facts(path: Path) -> dict:
    """The contract constants and function names of a job module, read with ast (nothing is executed)."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    facts: dict = {"functions": set()}
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            name = node.targets[0].id
            if name in CONSTANTS:
                try:
                    facts[name] = ast.literal_eval(node.value)
                except ValueError:
                    facts[name] = "<not a literal>"
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            facts["functions"].add(node.name)
    return facts


def test_names(path: Path) -> set[str]:
    if not path.exists():
        return set()
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return {n.name for n in ast.walk(tree) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
            and n.name.startswith("test_")}


def check(table: str, discovery: dict, analysis: dict, out: Path, run_tests: bool = True) -> tuple[list[str], dict]:
    """(problems, summary). No problems means the conversion may be recorded."""
    p: list[str] = []
    jobs = jobs_from_analysis(analysis)
    rows = discovery["mapping"]["columns"]
    allowed = {r.removeprefix("table:") for r in discovery.get("reads", []) if r.startswith("table:")} | {table}
    all_tests: set[str] = set()
    for job, producers in jobs.items():
        jf, tf = out / f"job_{job}.py", out / f"test_{job}.py"
        if not jf.exists():
            p.append(f"job {job}: {jf.name} is missing")
            continue
        if not tf.exists():
            p.append(f"job {job}: {tf.name} is missing")
        try:
            facts = module_facts(jf)
        except SyntaxError as e:
            p.append(f"{jf.name}: does not parse ({e.msg}, line {e.lineno})")
            continue
        for c in CONSTANTS:
            if c not in facts:
                p.append(f"{jf.name}: {c} is not defined as a literal at module level")
        for fn in ("build", "main"):
            if fn not in facts["functions"]:
                p.append(f"{jf.name}: function {fn}() is missing")
        if facts.get("TARGET") not in (None, table):
            p.append(f"{jf.name}: TARGET is {facts.get('TARGET')}, expected {table}")
        if facts.get("WRITE_MODE") not in (None,) and facts.get("WRITE_MODE") not in WRITE_MODES:
            p.append(f"{jf.name}: WRITE_MODE must be one of {', '.join(sorted(WRITE_MODES))}")
        reads = facts.get("READS") or []
        if isinstance(reads, list):
            if bad := sorted(set(r.upper() for r in reads) - allowed):
                p.append(f"{jf.name}: reads tables discovery did not find: {', '.join(bad)}")
        mapped = {r["target_column"] for r in rows
                  if r.get("producer") in producers and r["kind"] not in ("not_loaded", "unmapped")}
        cols = facts.get("OUTPUT_COLUMNS") or []
        if isinstance(cols, list):
            if missing := sorted(mapped - {c.upper() for c in cols}):
                p.append(f"{jf.name}: OUTPUT_COLUMNS lacks mapped column(s): {', '.join(missing)}")
            if extra := sorted({c.upper() for c in cols} - set(discovery.get("columns", {})) - mapped):
                p.append(f"{jf.name}: OUTPUT_COLUMNS has column(s) not in the target: {', '.join(extra)}")
        all_tests |= test_names(tf)

    cov_file = out / "coverage.json"
    untested: list[str] = []
    items = items_to_cover(analysis)
    if not cov_file.exists():
        p.append("coverage.json is missing")
    else:
        try:
            cov = json.loads(cov_file.read_text(encoding="utf-8"))
        except json.JSONDecodeError as e:
            cov = {"items": []}
            p.append(f"coverage.json is not valid JSON ({e.msg})")
        listed = {c.get("id"): c for c in cov.get("items", [])}
        for it in items:
            c = listed.get(it["id"])
            if c is None:
                p.append(f"coverage.json: {it['id']} is not covered ({it['text'][:70]})")
            elif c.get("test"):
                if c["test"] not in all_tests:
                    p.append(f"coverage.json: {it['id']} names test {c['test']}, which does not exist")
            elif not (c.get("how") and len(c["how"]) >= 15):
                p.append(f"coverage.json: {it['id']} has no test; explain in 'how' why it cannot be tested")
            else:
                untested.append(it["id"])
    if not (out / "conversion_notes.md").exists():
        p.append("conversion_notes.md is missing")
    p.extend(local_spark_only(out))

    test_result = None
    if run_tests and not p:
        r = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", str(out)],
                           capture_output=True, text=True, timeout=900)
        last = (r.stdout.strip().splitlines() or [""])[-1]
        test_result = last
        if r.returncode != 0:
            p.append(f"tests failed: {last}")
    return p, {"jobs": list(jobs), "tests": len(all_tests), "items": len(items), "untested": untested,
               "test_result": test_result}


REMOTE = re.compile(r"\.remote\(|SPARK_REMOTE|spark\.remote|sc://|jdbc:|teradatasql|boto3|\bconnect\(")
MASTER = re.compile(r"""\.master\(\s*(?:f?["']([^"']*)["'])?""")


def local_spark_only(out: Path) -> list[str]:
    """Unit tests run on the engineer's machine or in CI: local Spark only, no cluster, no database, no AWS."""
    p = []
    for f in sorted(out.rglob("*.py")):
        if not (f.name.startswith("test_") or f.name == "conftest.py") or "__pycache__" in f.parts:
            continue
        text = f.read_text(encoding="utf-8")
        for m in MASTER.finditer(text):
            if not (m.group(1) or "").startswith("local"):
                p.append(f"{f.name}: tests must use local Spark (.master(\"local[...]\")), found {m.group(0)}")
        if m := REMOTE.search(text):
            p.append(f"{f.name}: tests must not reach a cluster, database or AWS (found {m.group(0)!r})")
    return p


def fingerprint(out: Path) -> dict[str, str]:
    """sha256 of every file the converter wrote (not the files mig owns)."""
    owned = {"conversion_record.json", "reconciliation.json", "review.json"}
    files = {}
    for f in sorted(out.rglob("*")):
        if f.is_file() and f.name not in owned and "__pycache__" not in f.parts and f.suffix != ".pyc":
            files[f.relative_to(out).as_posix()] = "sha256:" + hashlib.sha256(f.read_bytes()).hexdigest()
    return files
