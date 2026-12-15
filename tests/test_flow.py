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
    main(["register", f"records/{TABLE}/discovery.json", "--wave", "1"])
    return {"work": work, "commit": commit}


def write_analysis(ws, **changes):
    a = {
        "object_id": TABLE,
        "summary": "One row per booking item from the last 400 days, with the member's latest tier.",
        "disposition": "REPLACE",
        "approach": "like_for_like",
        "confidence": 0.85,
        "reasons": ["Consumers read the lakehouse copy"],
        "evidence": [f"td-etl-scripts@{ws['commit']}:DATS/domain/booking_item_member_attr.bteq:12-61"],
        "gaps": ["MEMBER_ID join is case-insensitive in Teradata"],
        "needs_human": True,
        "authored_by": "agent",
    }
    a.update(changes)
    p = ws["work"] / "records" / TABLE / "analysis.json"
    p.write_text(json.dumps(a, indent=2))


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
    main(["override", TABLE, "disposition=RETIRE", "--as", "ashok", "--reason", "Dashboard retired"])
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
