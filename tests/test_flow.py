"""End-to-end test of the coordinator's rules, without any AI or Spark.

It plays the agents' part by writing the files they would write, and checks that:
  * steps run only in order,
  * an analysis with a bad citation is rejected,
  * only the domain owner can approve,
  * conversion is refused without an approval of the CURRENT analysis,
  * a human override locks the analysis and needs a new approval,
  * decisions cannot be edited or deleted.
"""
import json
import shutil
import sqlite3
import subprocess
from pathlib import Path

import pytest

from mig.cli import main
from mig.state import State

REPO = Path(__file__).resolve().parent.parent
TABLE = "DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR"


@pytest.fixture()
def ws(tmp_path, monkeypatch):
    """A workspace with a fake source repo holding a 256-line BTEQ script."""
    src = tmp_path / "td-etl-scripts"
    (src / "DATS/domain").mkdir(parents=True)
    (src / "DATS/domain/booking_item_member_attr.bteq").write_text(
        "\n".join(f"-- line {i}" for i in range(1, 257)) + "\n")
    for cmd in (["init", "-q"], ["add", "."],
                ["-c", "user.email=t@t", "-c", "user.name=t", "commit", "-qm", "init"]):
        subprocess.run(["git", "-C", str(src), *cmd], check=True)
    commit = subprocess.run(["git", "-C", str(src), "rev-parse", "--short", "HEAD"],
                            capture_output=True, text=True, check=True).stdout.strip()

    work = tmp_path / "work"
    work.mkdir()
    shutil.copytree(REPO / "tests" / "fixtures" / "records", work / "records")
    (work / "config.yaml").write_text(
        f"repos:\n  td-etl-scripts: {src}\n"
        "owners:\n  DM_DOMAIN: loyalty.owner\nclean_runs_required: 2\n")
    monkeypatch.chdir(work)
    main(["init"])
    main(["register", f"records/{TABLE}/discovery.json", "--wave", "1"])   # the fixture is a scan record
    return {"work": work, "commit": commit}


def write_analysis(ws, **changes):
    """Play the Designer: fill the template that `mig analyse` put in the task file."""
    d = ws["work"] / "records" / TABLE
    task = json.loads((d / "task_analyse.json").read_text())
    cite = f"td-etl-scripts@{ws['commit']}:DATS/domain/booking_item_member_attr.bteq:12-61"
    a = task["template"]
    a.update({
        "summary": "One row per booking item from the last 400 days, with the member's latest tier.",
        "disposition": "REPLACE",
        "approach": "like_for_like",
        "confidence": 0.85,
        "reasons": ["Consumers read the lakehouse copy"],
        "evidence": [cite],
        "gaps": ["MEMBER_ID join is case-insensitive in Teradata"],
        "needs_human": True,
        "notes_applied": task["notes"],
    })
    for p in a["producers"]:
        p.update({"action": "convert", "job": "booking_item_member_attr",
                  "notes": "the BTEQ insert that builds the table", "evidence": [cite]})
    for r in a["mapping_review"]:
        r.update({"verdict": "confirmed", "evidence": [cite]})
    for f in a["flag_decisions"]:
        f.update({"decision": "handled in the conversion as described in the gaps", "evidence": ["discovery:flags"]})
    a.update(changes)
    (d / "analysis.json").write_text(json.dumps(a, indent=2))


def write_conversion(ws, columns=None, reads=None, coverage=None, failing=False):
    """Play the Converter: a job that meets the contract, its tests, coverage and notes."""
    d = ws["work"] / "records" / TABLE
    task = json.loads((d / "task_convert.json").read_text())
    out = ws["work"] / "output" / "pyspark" / TABLE
    out.mkdir(parents=True, exist_ok=True)
    job = task["jobs"][0]
    cols = job["output_columns"] if columns is None else columns
    rd = task["allowed_reads"] if reads is None else reads
    (out / f"job_{job['job']}.py").write_text(
        f"TARGET = {TABLE!r}\nREADS = {rd!r}\nOUTPUT_COLUMNS = {cols!r}\nWRITE_MODE = 'overwrite'\n\n"
        "def build(inputs, params):\n    return inputs\n\n\ndef main(argv=None):\n    pass\n")
    (out / f"test_{job['job']}.py").write_text(
        "def test_case_insensitive_member_join():\n    assert 'm001'.lower() == 'M001'.lower()\n\n\n"
        f"def test_runs():\n    assert {not failing!r}\n")
    items = coverage if coverage is not None else [
        {"id": i["id"], "test": "test_case_insensitive_member_join", "how": "unit test"} for i in task["items_to_cover"]]
    (out / "coverage.json").write_text(json.dumps({"items": items}))
    (out / "conversion_notes.md").write_text("notes\n")
    return out


def write_review(ws, **changes):
    """Play the Reviewer: fill the template from `mig review` with clean verdicts."""
    d = ws["work"] / "records" / TABLE
    task = json.loads((d / "task_review.json").read_text())
    cite = f"td-etl-scripts@{ws['commit']}:DATS/domain/booking_item_member_attr.bteq:12-61"
    r = task["template"]
    r["summary"] = "The job matches the Teradata insert column by column; joins and filters carried over."
    for j in r["jobs"]:
        j.update({"verdict": "ok", "note": "matches"})
    for c in r["columns"]:
        c.update({"verdict": "matches", "source": [cite], "job_lines": f"job_{c['job']}.py:1-3"})
    for c in r["context"]:
        c.update({"verdict": "matches", "job_lines": "job_booking_item_member_attr.py:5-6"})
    for i in r["items"]:
        i.update({"verdict": "handled", "test": "test_case_insensitive_member_join"})
    r.update(changes)
    out = ws["work"] / "output" / "pyspark" / TABLE
    (out / "review.json").write_text(json.dumps(r, indent=2))
    return r


def stage():
    return State("state.db").stage(TABLE)


def refused(argv):
    with pytest.raises(SystemExit) as e:
        main(argv)
    return e.value.code == 2


def test_happy_path_and_gates(ws):
    assert stage() == "discovered"
    assert refused(["convert", TABLE])                       # cannot skip ahead

    main(["analyse", TABLE, "--note", "check the tier join"])
    write_analysis(ws)                                        # the Designer agent's output
    main(["record-analysis", TABLE])
    assert stage() == "analysed"

    assert refused(["convert", TABLE])                        # not approved yet
    assert refused(["approve", TABLE, "--as", "someone.else"])  # not the owner
    main(["approve", TABLE, "--as", "loyalty.owner"])
    assert stage() == "approved"
    main(["convert", TABLE])                                  # gate passes


def test_bad_citation_rejected(ws):
    main(["analyse", TABLE])
    write_analysis(ws, evidence=[f"td-etl-scripts@{ws['commit']}:DATS/domain/booking_item_member_attr.bteq:250-300"])
    assert refused(["record-analysis", TABLE])                # file has only 256 lines


def test_changed_analysis_needs_new_approval(ws):
    main(["analyse", TABLE])
    write_analysis(ws)
    main(["record-analysis", TABLE])
    main(["approve", TABLE, "--as", "loyalty.owner"])
    write_analysis(ws, confidence=0.9)                        # analysis changed after approval
    assert refused(["convert", TABLE])


def test_override_locks_and_resets(ws):
    main(["analyse", TABLE])
    write_analysis(ws)
    main(["record-analysis", TABLE])
    main(["approve", TABLE, "--as", "loyalty.owner"])
    main(["override", TABLE, "disposition=RETIRE", "approach=not_applicable",
          "--as", "ashok", "--reason", "The dashboard that reads it was retired", "--apply"])
    assert stage() == "analysed"                              # needs approval again
    assert refused(["analyse", TABLE])                        # agent may not overwrite a human version
    hist = ws["work"] / "records" / TABLE / "history"
    assert any(hist.glob("analysis-*.json"))                  # earlier version kept


def test_decisions_are_insert_only(ws):
    main(["analyse", TABLE])
    write_analysis(ws)
    main(["record-analysis", TABLE])
    conn = sqlite3.connect("state.db")
    with pytest.raises(sqlite3.DatabaseError):
        conn.execute("UPDATE decisions SET status = 'approved'")
    with pytest.raises(sqlite3.DatabaseError):
        conn.execute("DELETE FROM decisions")


def test_rescan_with_change_resets_stage(ws):
    main(["analyse", TABLE])
    write_analysis(ws)
    main(["record-analysis", TABLE])
    d = json.loads((ws["work"] / "records" / TABLE / "discovery.json").read_text())
    d["pii"].append("TIER_CODE")
    new = ws["work"] / "scan.json"
    new.write_text(json.dumps(d))
    main(["register", str(new)])
    assert stage() == "discovered"


@pytest.mark.parametrize("change, message", [
    ({"discovery_hash": "sha256:" + "0" * 64}, "discovery changed after the task"),
    ({"producers": [{"producer": "proc:SOMETHING.ELSE", "action": "convert", "job": "j",
                     "notes": "not a producer of this table", "evidence": ["discovery:producer"]}]},
     "producers without an action"),
    ({"flag_decisions": [{"flag": "cycle", "decision": "there is no cycle here", "evidence": []}]},
     "decisions for flags discovery does not have"),
    ({"needs_human": False}, "needs_human must be true"),
])
def test_analysis_gate_refuses(ws, capsys, change, message):
    main(["analyse", TABLE])
    write_analysis(ws, **change)
    assert refused(["record-analysis", TABLE])
    assert message in capsys.readouterr().err


def test_analysis_gate_mapping_rules(ws, capsys):
    main(["analyse", TABLE])
    write_analysis(ws)
    p = ws["work"] / "records" / TABLE / "analysis.json"
    a = json.loads(p.read_text())
    a["mapping_review"][0]["verdict"] = "pending"
    a["mapping_review"][1].update({"verdict": "corrected", "evidence": []})
    a["mapping_review"] = a["mapping_review"][:-1]                      # one row left out
    p.write_text(json.dumps(a))
    assert refused(["record-analysis", TABLE])
    err = capsys.readouterr().err
    assert "is still pending" in err and "give the correct 'rule' and evidence" in err
    assert "mapping rows without a verdict" in err


def test_plan_proposes_waves_in_dependency_order(tmp_path, monkeypatch, capsys):
    import yaml
    shutil.copytree(REPO / "sample/teradata", tmp_path / "td")
    (tmp_path / "config.yaml").write_text(yaml.safe_dump({"repos": {"td": {"path": "td"}}}))
    monkeypatch.chdir(tmp_path)
    main(["init"]); main(["scan", "--as", "t"]); main(["plan"])
    import csv
    rows = {r["table"]: r for r in csv.DictReader(open("estate/wave_plan.csv"))}
    assert rows["LANDING.BOOKING_ITEM_RAW"]["proposed_wave"] == "1"
    assert rows["DM_ORDER.BOOKING_ITEM"]["proposed_wave"] == "2"
    assert rows["DM_MART.MEMBER_SEGMENT"]["proposed_wave"] == "6"
    assert rows["DM_ARCHIVE.BOOKING_ITEM_2019"]["proposed_wave"] == "RETIRE?"           # no job runs it
    assert rows["DM_MART.ROUTE_REVENUE_DAILY"]["proposed_wave"] == "4"                 # no consumer is a note only
    assert "check who reads it" in rows["DM_MART.ROUTE_REVENUE_DAILY"]["note"]
    assert "REF.FX_RATE" in rows["DM_ORDER.BOOKING_ITEM"]["note"]                      # replicate during parallel run


def test_missing_flag_decision_refused(ws, capsys):
    d = ws["work"] / "records" / TABLE / "discovery.json"
    rec = json.loads(d.read_text())
    rec["flags"] = ["no_consumer"]                       # a record whose table has a flag
    (ws["work"] / "flagged.json").write_text(json.dumps({k: v for k, v in rec.items() if k != "input_hash"}))
    main(["register", "flagged.json"])
    main(["analyse", TABLE])
    write_analysis(ws, flag_decisions=[])
    assert refused(["record-analysis", TABLE])
    assert "flags without a decision: no_consumer" in capsys.readouterr().err


# --------------------------------------------------------------------------- mig pending
def _pending(capsys, *who):
    capsys.readouterr()
    main(["pending", *(["--as", who[0]] if who else [])])
    return capsys.readouterr().out


def test_pending_follows_the_table_through_its_decisions(ws, capsys):
    assert "[do] " + TABLE in _pending(capsys) and f"/analyse {TABLE}" in _pending(capsys)
    main(["analyse", TABLE]); write_analysis(ws)
    capsys.readouterr()
    main(["record-analysis", TABLE])
    assert "Waiting on people: 1 approval(s) (loyalty.owner 1)" in capsys.readouterr().out   # the footer
    out = _pending(capsys, "loyalty.owner")
    assert f"[APPROVE] {TABLE}" in out and "needs human review" in out
    assert "Nothing is waiting on sales.owner." in _pending(capsys, "sales.owner")

    main(["reject", TABLE, "--as", "loyalty.owner", "--reason", "tier join must be explained"])
    out = _pending(capsys)
    assert "rework the analysis" in out and "tier join must be explained" in out

    main(["analyse", TABLE, "--note", "explain the tier join"]); write_analysis(ws)
    main(["record-analysis", TABLE])
    main(["approve", TABLE, "--as", "loyalty.owner"])
    out = _pending(capsys)
    assert f"/convert {TABLE}" in out and "APPROVE" not in out
    assert "Nothing is waiting on loyalty.owner." in _pending(capsys, "loyalty.owner")


def test_pending_shows_re_approval_after_the_record_changes(ws, capsys):
    main(["analyse", TABLE]); write_analysis(ws)
    main(["record-analysis", TABLE]); main(["approve", TABLE, "--as", "loyalty.owner"])
    rec = json.loads((ws["work"] / "records" / TABLE / "discovery.json").read_text())
    rec["pii"] = rec["pii"] + ["PNR"]                           # the scan record changed after approval
    (ws["work"] / "changed.json").write_text(json.dumps({k: v for k, v in rec.items() if k != "input_hash"}))
    main(["register", "changed.json"])
    out = _pending(capsys)
    assert f"[RE-APPROVE] {TABLE}" in out
    main(["analyse", TABLE]); write_analysis(ws); main(["record-analysis", TABLE])
    assert "re-approval: an earlier version was approved" in _pending(capsys, "loyalty.owner")


def test_record_analysis_ends_with_who_must_act(ws, capsys):
    main(["analyse", TABLE]); write_analysis(ws)
    capsys.readouterr()
    main(["record-analysis", TABLE])
    out = capsys.readouterr().out
    assert "ACTION NEEDED - HUMAN REVIEW: loyalty.owner must review this analysis before approving." in out
    assert "Why: 1 gap(s)" in out and "Gaps to check:" in out
    assert f"python -m mig approve {TABLE} --as loyalty.owner" in out
    main(["analyse", TABLE]); write_analysis(ws, gaps=[], needs_human=False)
    capsys.readouterr()
    main(["record-analysis", TABLE])
    out = capsys.readouterr().out
    assert "ACTION NEEDED - APPROVAL: loyalty.owner must approve or reject this analysis." in out
    assert "HUMAN REVIEW" not in out


def test_every_step_says_whether_a_person_must_act(ws, capsys):
    from mig.state import State
    def run(*argv):
        capsys.readouterr()
        main(list(argv))
        return capsys.readouterr().out

    out = run("register", f"records/{TABLE}/discovery.json")
    assert "NEXT STEP (no human decision needed): analyse" in out

    main(["analyse", TABLE]); write_analysis(ws); main(["record-analysis", TABLE])
    out = run("reject", TABLE, "--as", "loyalty.owner", "--reason", "explain the tier join")
    assert "ACTION NEEDED - REWORK: the engineers must rework the analysis" in out
    assert "explain the tier join" in out

    main(["analyse", TABLE]); write_analysis(ws); main(["record-analysis", TABLE])
    out = run("approve", TABLE, "--as", "loyalty.owner")
    assert "NEXT STEP (no human decision needed): convert" in out

    main(["convert", TABLE])
    job_dir = write_conversion(ws)
    out = run("record-conversion", TABLE)
    assert "ACTION NEEDED - REVIEW: the engineers must review the conversion and sign it off" in out

    main(["review", TABLE]); write_review(ws)
    out = run("record-review", TABLE, "--as", "an.engineer")
    assert "NEXT STEP (no human decision needed): draft the validation file" in out

    out = run("validation", TABLE)
    assert "ACTION NEEDED - VALIDATION FILE: an.engineer must complete the validation file" in out
    import yaml
    vf = ws["work"] / "records" / TABLE / "validation.yaml"
    v = yaml.safe_load(vf.read_text()); v["keys"] = ["BOOKING_ITEM_ID"]; vf.write_text(yaml.safe_dump(v))
    out = run("validation", TABLE)
    assert "ACTION NEEDED - VALIDATION APPROVAL: loyalty.owner must approve the validation file" in out
    out = run("approve-validation", TABLE, "--as", "loyalty.owner")
    assert "NEXT STEP (no human decision needed): run the next parallel-run reconciliation" in out

    st = State(ws["work"] / "state.db")
    st.set_stage(TABLE, "in_parallel_run")
    (job_dir / "reconciliation.json").write_text(json.dumps([{"clean": False}]))
    assert "[do] " + TABLE in _pending(capsys)
    from mig.cli import _table_blocks
    capsys.readouterr(); _table_blocks([TABLE])
    assert "ACTION NEEDED - INVESTIGATE" in capsys.readouterr().out
    st.set_stage(TABLE, "reconciled")
    capsys.readouterr(); _table_blocks([TABLE])
    assert "ACTION NEEDED - CUTOVER DECISION: loyalty.owner must decide the cutover" in capsys.readouterr().out



# --------------------------------------------------------------------------- the conversion gate
def _approved(ws):
    main(["analyse", TABLE]); write_analysis(ws); main(["record-analysis", TABLE])
    main(["approve", TABLE, "--as", "loyalty.owner"])
    main(["convert", TABLE])
    return json.loads((ws["work"] / "records" / TABLE / "task_convert.json").read_text())


def test_convert_task_comes_from_the_approved_analysis(ws):
    task = _approved(ws)
    assert [j["job"] for j in task["jobs"]] == ["booking_item_member_attr"]
    assert task["jobs"][0]["output_columns"][:2] == ["BOOKING_ITEM_ID", "PNR"]
    assert [i["id"] for i in task["items_to_cover"]] == ["G1"]
    assert "DM_ORDER.BOOKING_ITEM" in task["allowed_reads"]


def test_good_conversion_is_recorded_with_a_fingerprint(ws):
    _approved(ws)
    out = write_conversion(ws)
    main(["record-conversion", TABLE])
    assert stage() == "converted"
    rec = json.loads((out / "conversion_record.json").read_text())
    assert "job_booking_item_member_attr.py" in rec["files"] and "passed" in rec["tests"]


@pytest.mark.parametrize("kwargs, message", [
    ({"columns": ["BOOKING_ITEM_ID"]}, "OUTPUT_COLUMNS lacks mapped column(s)"),
    ({"reads": ["DM_ORDER.BOOKING_ITEM", "SECRET.TABLE"]}, "reads tables discovery did not find: SECRET.TABLE"),
    ({"coverage": []}, "G1 is not covered"),
    ({"coverage": [{"id": "G1", "test": "test_that_does_not_exist"}]}, "which does not exist"),
    ({"coverage": [{"id": "G1", "test": None, "how": "n/a"}]}, "explain in 'how'"),
    ({"failing": True}, "tests failed"),
])
def test_conversion_gate_refuses(ws, capsys, kwargs, message):
    _approved(ws)
    write_conversion(ws, **kwargs)
    assert refused(["record-conversion", TABLE])
    assert message in capsys.readouterr().err
    assert stage() == "approved"


@pytest.mark.parametrize("line, message", [
    ("spark = SparkSession.builder.master('yarn').getOrCreate()", "tests must use local Spark"),
    ("spark = SparkSession.builder.remote('sc://cluster:15002').getOrCreate()", "must not reach a cluster"),
    ("import teradatasql", "must not reach a cluster, database or AWS"),
])
def test_conversion_gate_refuses_tests_that_leave_the_machine(ws, capsys, line, message):
    _approved(ws)
    out = write_conversion(ws)
    tf = out / "test_booking_item_member_attr.py"
    tf.write_text(f"# {line}\n" + tf.read_text())
    assert refused(["record-conversion", TABLE])
    assert message in capsys.readouterr().err


def test_local_spark_tests_pass_the_gate(ws):
    _approved(ws)
    out = write_conversion(ws)
    tf = out / "test_booking_item_member_attr.py"
    tf.write_text("# spark = SparkSession.builder.master('local[1]').getOrCreate()\n" + tf.read_text())
    main(["record-conversion", TABLE])
    assert stage() == "converted"


def test_review_refused_when_code_changed_after_record_conversion(ws, capsys):
    _approved(ws)
    out = write_conversion(ws)
    main(["record-conversion", TABLE])
    (out / "review.json").write_text(json.dumps({"mismatches": [], "observations": []}))
    job = next(out.glob("job_*.py"))
    job.write_text(job.read_text() + "\n# edited after the gate\n")
    assert refused(["record-review", TABLE, "--as", "an.engineer"])
    assert "the code changed after record-conversion" in capsys.readouterr().err



# --------------------------------------------------------------------------- review
def _converted(ws):
    _approved(ws)
    write_conversion(ws)
    main(["record-conversion", TABLE])
    main(["review", TABLE])


def test_clean_review_is_checked_then_signed_off_by_a_person(ws, capsys):
    _converted(ws)
    write_review(ws)
    capsys.readouterr()
    main(["check-review", TABLE])
    out = capsys.readouterr().out
    assert "ACTION NEEDED - REVIEW SIGN-OFF" in out and stage() == "converted"   # check-review signs nothing
    main(["record-review", TABLE, "--as", "an.engineer"])
    assert stage() == "reviewed"


def _incomplete(r):
    r["columns"][0]["verdict"] = "pending"
    return r["columns"]


@pytest.mark.parametrize("edit, message", [
    (lambda r: _incomplete(r), "verdict must be matches or mismatch"),
    (lambda r: r["columns"].pop(), "columns not reviewed"),
    (lambda r: r["columns"][0].update(job_lines="job_booking_item_member_attr.py:1-999"), "is outside"),
    (lambda r: r["columns"][0].update(source=[]), "cite the Teradata lines"),
    (lambda r: r["columns"][0].update(verdict="mismatch"), "but 'mismatches' is empty"),
    (lambda r: r["items"].clear(), "gaps/flags not reviewed: G1"),
    (lambda r: r.update(conversion_fingerprint="sha256:" + "0" * 64), "the review is of other code"),
])
def test_incomplete_review_is_refused(ws, capsys, edit, message):
    _converted(ws)
    r = write_review(ws)
    edit(r)
    (ws["work"] / "output" / "pyspark" / TABLE / "review.json").write_text(json.dumps(r))
    assert refused(["check-review", TABLE])
    assert message in capsys.readouterr().err
    assert refused(["record-review", TABLE, "--as", "an.engineer"])


def test_mismatch_blocks_sign_off_and_sends_the_table_back_to_convert(ws, capsys):
    _converted(ws)
    r = write_review(ws)
    r["columns"][0]["verdict"] = "mismatch"
    r["mismatches"] = [{"where": "MEMBER_ID join", "expected": "case-insensitive", "found": "raw equality",
                        "severity": "high"}]
    (ws["work"] / "output" / "pyspark" / TABLE / "review.json").write_text(json.dumps(r))
    capsys.readouterr()
    main(["check-review", TABLE])
    assert "ACTION NEEDED - FIX" in capsys.readouterr().out
    assert refused(["record-review", TABLE, "--as", "an.engineer"])
    assert "[do] " + TABLE in _pending(capsys) and "fix the conversion" in _pending(capsys)
    main(["convert", TABLE])                                   # the fix starts from 'converted'
    write_conversion(ws)
    main(["record-conversion", TABLE])
    assert stage() == "converted"



# --------------------------------------------------------------------------- mig override (analysis)
def _analysed(ws):
    main(["analyse", TABLE]); write_analysis(ws); main(["record-analysis", TABLE])
    return ws["work"] / "records" / TABLE / "analysis.json"


def test_override_preview_writes_nothing(ws, capsys):
    path = _analysed(ws)
    before = path.read_text()
    capsys.readouterr()
    main(["override", TABLE, "column", "TIER_CODE", "note=checked with the loyalty team", "remove_gap", "1"])
    out = capsys.readouterr().out
    assert "column TIER_CODE" in out and "gap 1 removed" in out and "Nothing written" in out
    assert path.read_text() == before


def test_override_apply_changes_sections_and_records_who_and_what(ws, capsys):
    path = _analysis = _analysed(ws)
    cite = f"td-etl-scripts@{ws['commit']}:DATS/domain/booking_item_member_attr.bteq:12-61"
    main(["override", TABLE,
          "producer", "booking_item_member_attr.bteq", "job=bima_job", "notes=renamed by the team lead",
          "column", "ROUTE", "verdict=corrected", "rule=TRIM(ORIGIN) || '-' || TRIM(DESTINATION)", f"evidence={cite}",
          "confidence=0.9",
          "--as", "team.lead", "--reason", "agreed in the design review", "--apply"])
    a = json.loads(path.read_text())
    assert a["authored_by"] == "human" and a["confidence"] == 0.9
    assert a["producers"][0]["job"] == "bima_job"
    route = next(r for r in a["mapping_review"] if r["target_column"] == "ROUTE")
    assert route["verdict"] == "corrected" and cite in route["evidence"]
    last = list(sqlite3.connect("state.db").execute("SELECT status, actor, reason FROM decisions ORDER BY rowid"))[-1]
    assert last[0] == "overridden" and last[1] == "team.lead" and "column ROUTE" in last[2]
    capsys.readouterr()
    main(["pending", "--as", "loyalty.owner"])
    assert f"[APPROVE] {TABLE}" in capsys.readouterr().out


@pytest.mark.parametrize("changes, message", [
    (["column", "ROUTE", "verdict=corrected"], "give the correct 'rule' and evidence"),
    (["needs_human=false"], "needs_human must be true"),
    (["add_evidence", "td-etl-scripts@0000000:DATS/x.bteq:1-2"], ""),
    (["producer", "nothing_like_this", "job=x"], "matches 0 producers"),
    (["column", "NOT_A_COLUMN", "note=x"], "matches 0 mapping rows"),
    (["flag", "cycle", "decision=there is no cycle here"], "is not in this analysis"),
    (["remove_gap", "9"], "remove_gap needs a gap number"),
    (["colour=blue"], "cannot read"),
])
def test_override_refused_when_unclear_or_the_result_would_fail_the_gate(ws, capsys, changes, message):
    path = _analysed(ws)
    before = path.read_text()
    assert refused(["override", TABLE, *changes, "--as", "x", "--reason", "a long enough reason", "--apply"])
    assert message in capsys.readouterr().err
    assert path.read_text() == before


def test_override_apply_needs_a_person_and_a_reason(ws, capsys):
    _analysed(ws)
    assert refused(["override", TABLE, "confidence=0.9", "--apply"])
    assert "--apply needs --as" in capsys.readouterr().err
