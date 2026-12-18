"""Estate scan: every repo once, one graph, levels, flags, records, diff and re-registration."""
import json
import shutil
from pathlib import Path

import pytest
import yaml

from mig.scanner.estate import run
from mig.scanner.sql import analyse_statement

ROOT = Path(__file__).resolve().parent.parent
SAMPLE = ROOT / "sample/teradata"


def _scan(tmp_path, repos, overrides=None, write=True):
    if overrides is not None:
        (tmp_path / "overrides").mkdir(exist_ok=True)
        (tmp_path / "overrides/overrides.yaml").write_text(yaml.safe_dump(overrides))
    return run({"repos": repos}, tmp_path, tmp_path / "estate", tmp_path / "records", write=write)


def test_sample_estate_levels_producers_and_flags(tmp_path):
    r = _scan(tmp_path, {"src": {"path": str(SAMPLE)}})
    t = r["tables"]
    assert {k: v["level"] for k, v in t.items() if k.startswith("table:") and v["producers"]} == {
        "table:LANDING.BOOKING_ITEM_RAW": 1, "table:LANDING.BOOKING_CANCEL_RAW": 1,
        "table:LANDING.MEMBER_TIER_RAW": 1, "table:LANDING.MEMBER_RAW": 1, "table:LANDING.POINTS_TXN_RAW": 1,
        "table:DM_ORDER.BOOKING_ITEM": 2, "table:ADS_DOMAIN.MEMBER_TIER_HIST": 2, "table:ADS_DOMAIN.MEMBER": 2,
        "table:ETL_CTRL.DQ_REJECT": 2, "table:DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR": 3,
        "table:DM_LOYALTY.POINTS_LEDGER": 3, "table:DM_ARCHIVE.BOOKING_ITEM_2019": 3,
        "table:DM_LOYALTY.POINTS_BALANCE": 4, "table:DM_MART.ROUTE_REVENUE_DAILY": 4,
        "table:DM_MART.MEMBER_360": 5, "table:ETL_CTRL.JOB_RUN_LOG": 5, "table:DM_MART.MEMBER_SEGMENT": 6,
        "table:DM_MART.V_MEMBER_360_ACTIVE": 7}
    assert t["table:REF.FX_RATE"]["flags"] == ["no_producer_found"]
    assert t["external:oracle:LOYALTY.MEMBER_TIER"]["flags"] == ["external_source"]
    assert "control_table" in t["table:ETL_CTRL.JOB_RUN_LOG"]["flags"]
    assert "dynamic_sql_in_producer" in t["table:DM_ORDER.BOOKING_ITEM"]["flags"]
    assert [k for k, v in t.items() if "not_scheduled" in v["flags"]] == ["table:DM_ARCHIVE.BOOKING_ITEM_2019"]
    assert "multiple_producers" in t["table:DM_LOYALTY.POINTS_LEDGER"]["flags"]
    assert "no_ddl" not in t["table:DM_MART.V_MEMBER_360_ACTIVE"]["flags"]          # a view has no table DDL
    assert "table:M" not in t                                                        # UPDATE m FROM ... m
    assert sum(f.get("unparsed", 0) for f in r["files"]) == 0
    assert not any(f["kind"] == "seed" and f.get("objects") for f in r["files"])   # seed rows are not producers
    assert "ETL_CTRL.JOB_RUN_LOG" not in r["records"]                              # control tables get no record


def test_records_carry_chain_reads_and_upstream(tmp_path):
    recs = _scan(tmp_path, {"src": {"path": str(SAMPLE)}})["records"]
    bk = recs["DM_ORDER.BOOKING_ITEM"]
    assert bk["producer"]["type"] == "stored_procedure"
    assert [c.split(":", 1)[1] for c in bk["producer"]["chain"]] == [
        "azkaban/sp_load_booking_item.job", "scripts/run_sp_load_booking_item.sh",
        "bteq/call_sp_load_booking_item.bteq", "procedures/DM_ORDER.SP_LOAD_BOOKING_ITEM.sql"]
    # volatile tables are resolved to the real sources they were built from
    assert bk["reads"] == ["table:LANDING.BOOKING_CANCEL_RAW", "table:LANDING.BOOKING_ITEM_RAW", "table:REF.FX_RATE"]
    # every producer of a table has its own chain and schedule (it was only the main producer's)
    led = recs["DM_LOYALTY.POINTS_LEDGER"]
    assert led["producer"]["id"] == "proc:DM_LOYALTY.SP_ACCRUE_FLIGHT_POINTS"
    assert led["schedule"] == {"job": "sp_accrue_flight_points", "waits": ["check_booking_item", "check_member_tier_hist"]}
    (other,) = led["other_producers"]
    assert [c.split(":", 1)[1] for c in other["chain"]] == [
        "azkaban/sp_load_points_ledger.job", "bteq/call_sp_load_points_ledger.bteq",
        "procedures/DM_LOYALTY.SP_LOAD_POINTS_LEDGER.sql"]
    assert other["schedule"] == {"job": "sp_load_points_ledger", "waits": ["sp_load_member"]}
    # a table with two producers reads what both read (it was only the main producer's reads)
    assert recs["DM_LOYALTY.POINTS_LEDGER"]["reads"] == [
        "table:ADS_DOMAIN.MEMBER", "table:ADS_DOMAIN.MEMBER_TIER_HIST", "table:DM_ORDER.BOOKING_ITEM",
        "table:LANDING.POINTS_TXN_RAW"]
    merge = next(s for s in bk["statements"] if s["type"] == "MERGE")
    assert (merge["start"], merge["end"]) == (191, 207)
    lnd = recs["LANDING.BOOKING_ITEM_RAW"]
    assert lnd["producer"]["type"] == "informatica" and lnd["reads"] == ["external:file:BOOKING_EXTRACT"]
    assert any(tr.get("filter") for tr in lnd["transformations"])
    assert lnd["schedule"]["job"] == "infa_wf_lnd_booking_daily"
    top = recs["DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR"]
    assert {u["node"] for u in top["upstream"] if u["level"] == 0} == {
        "external:file:BOOKING_EXTRACT", "external:oracle:LOYALTY.MEMBER_TIER", "table:REF.FX_RATE"}
    assert top["runtime_edges"][0]["to"] == "airflow:dag_replicate_td_booking_item_member_attr"


def test_shared_scripts_resolved_from_job_arguments(tmp_path):
    recs = _scan(tmp_path, {"src": {"path": str(SAMPLE)}})["records"]
    seg = recs["DM_MART.MEMBER_SEGMENT"]                 # run_mart_script.sh member_segment -> bteq/${NAME}.bteq
    assert [c.split(":", 1)[1] for c in seg["producer"]["chain"]] == ["azkaban/member_segment.job",
                                                                     "bteq/member_segment.bteq"]
    assert seg["runtime_edges"][0]["to"] == "airflow:dag_bi_extract_member_segment"
    m360 = recs["DM_MART.MEMBER_360"]                    # run_bteq.sh bteq/call_sp_build_member_360.bteq
    assert m360["producer"]["chain"][-1].endswith("procedures/DM_MART.SP_BUILD_MEMBER_360.sql")
    assert m360["schedule"]["waits"] == ["booking_item_member_attr", "sp_load_points_ledger", "sp_accrue_flight_points"]


def test_unreadable_sql_is_reported_not_fatal():
    assert analyse_statement("MERGE'")["type"] == "UNPARSED"


def _bteq_repo(tmp_path, pairs):
    repo = tmp_path / "repo"
    (repo / "bteq").mkdir(parents=True)
    for i, (src, tgt) in enumerate(pairs):
        (repo / f"bteq/load_{i}.bteq").write_text(f"INSERT INTO {tgt} SELECT * FROM {src};\n")
    return repo


def test_any_depth_is_levelled(tmp_path):
    chain = [(f"S.T{i}", f"S.T{i + 1}") for i in range(12)]
    t = _scan(tmp_path, {"r": {"path": str(_bteq_repo(tmp_path, chain))}}, write=False)["tables"]
    assert t["table:S.T0"]["level"] == 0 and t["table:S.T12"]["level"] == 12


def test_cycle_is_grouped_and_flagged(tmp_path):
    pairs = [("S.SRC", "S.A"), ("S.A", "S.B"), ("S.B", "S.A"), ("S.B", "S.C")]
    t = _scan(tmp_path, {"r": {"path": str(_bteq_repo(tmp_path, pairs))}}, write=False)["tables"]
    assert t["table:S.A"]["cycle_group"] == ["table:S.A", "table:S.B"]
    assert "cycle" in t["table:S.B"]["flags"]
    assert t["table:S.A"]["level"] == t["table:S.B"]["level"] == 1 and t["table:S.C"]["level"] == 2


def test_found_source_is_picked_up_on_rescan(tmp_path):
    repos = {"src": {"path": str(SAMPLE)}}
    first = _scan(tmp_path, repos, overrides={})
    assert first["diff"]["first_scan"]
    again = _scan(tmp_path, repos, overrides={})
    assert not again["diff"]["added_edges"] and not again["diff"]["changed_records"]
    found = _scan(tmp_path, repos, overrides={"edges": [{
        "producer": "treasury_fx_feed", "writes": "REF.FX_RATE", "reads": ["external:api:TREASURY_FX"],
        "author": "data.architect", "reason": "loaded by the treasury team's feed, outside these repos"}]})
    t, d = found["tables"], found["diff"]
    assert t["table:REF.FX_RATE"]["level"] == 1 and t["table:REF.FX_RATE"]["flags"] == []
    assert "writes: manual:treasury_fx_feed -> table:REF.FX_RATE" in d["added_edges"]
    assert "DM_ORDER.BOOKING_ITEM" in d["changed_records"]          # its upstream changed
    assert d["level_changes"]["table:REF.FX_RATE"] == [0, 1]


def test_cli_scan_resets_approved_table_when_its_record_changes(tmp_path, monkeypatch, capsys):
    from mig.cli import main
    from mig.state import State
    src = tmp_path / "td"
    shutil.copytree(SAMPLE, src)
    (tmp_path / "config.yaml").write_text(yaml.safe_dump({"repos": {"td": {"path": "td"}}}))
    monkeypatch.chdir(tmp_path)
    main(["init"]); main(["scan", "--as", "tester"])
    main(["register", "records/DM_ORDER.BOOKING_ITEM/scan.json"])
    State(tmp_path / "state.db").set_stage("DM_ORDER.BOOKING_ITEM", "approved")
    main(["scan", "--as", "tester"])
    assert State(tmp_path / "state.db").stage("DM_ORDER.BOOKING_ITEM") == "approved"   # nothing changed

    p = src / "procedures/DM_ORDER.SP_LOAD_BOOKING_ITEM.sql"   # the procedure now also reads a new table
    p.write_text(p.read_text().replace("FROM    REF.FX_RATE", "FROM    REF.FX_RATE_V2"))
    capsys.readouterr()
    main(["scan", "--as", "tester", "--table", "DM_ORDER.BOOKING_ITEM"])
    out = capsys.readouterr().out
    assert "RE-APPROVAL NEEDED: DM_ORDER.BOOKING_ITEM" in out
    assert "ACTION NEEDED - RE-APPROVAL: 1 table(s) changed after analysis or approval." in out
    st = State(tmp_path / "state.db")
    assert st.stage("DM_ORDER.BOOKING_ITEM") == "discovered"
    assert len(st.scans()) == 3
    diff = json.loads((tmp_path / "estate/scan_diff.json").read_text())
    assert "table:REF.FX_RATE_V2" in diff["new_tables"]


def test_every_record_the_scanner_writes_passes_the_schema(tmp_path):
    from mig.cli import validate
    recs = _scan(tmp_path, {"src": {"path": str(SAMPLE)}})["records"]
    assert {t: validate(r, "discovery.schema.json") for t, r in recs.items()} == {t: [] for t in recs}


def test_overrides_without_author_or_reason_are_refused(tmp_path):
    from mig.scanner.estate import OverrideError
    with pytest.raises(OverrideError, match="'reason' is required"):
        _scan(tmp_path, {"src": {"path": str(SAMPLE)}},
              overrides={"tables": {"DM_MART.MEMBER_360": {"add_pii": ["FULL_NAME"], "author": "a"}}})
    with pytest.raises(OverrideError, match="unknown section"):
        _scan(tmp_path, {"src": {"path": str(SAMPLE)}}, overrides={"table": {}})


def test_table_overrides_reach_graph_and_record(tmp_path):
    r = _scan(tmp_path, {"src": {"path": str(SAMPLE)}}, overrides={"tables": {"DM_MART.MEMBER_360": {
        "add_pii": ["FULL_NAME"], "add_reads": ["REF.COUNTRY"], "remove_reads": ["DM_LOYALTY.POINTS_BALANCE"],
        "author": "data.architect", "reason": "country lookup in dynamic SQL; balance read is dead code"}}})
    rec = r["records"]["DM_MART.MEMBER_360"]
    assert "FULL_NAME" in rec["pii"]
    assert "table:REF.COUNTRY" in rec["reads"] and "table:DM_LOYALTY.POINTS_BALANCE" not in rec["reads"]
    assert rec["overrides_applied"][0]["author"] == "data.architect"
    assert "proc:DM_MART.SP_BUILD_MEMBER_360" in r["tables"]["table:REF.COUNTRY"]["consumers"]   # in the graph too
    assert "proc:DM_MART.SP_BUILD_MEMBER_360" not in r["tables"]["table:DM_LOYALTY.POINTS_BALANCE"]["consumers"]


def test_register_refuses_a_bad_record_and_changes_nothing(tmp_path, monkeypatch, capsys):
    from mig.cli import main
    monkeypatch.chdir(tmp_path)
    recs = _scan(tmp_path, {"src": {"path": str(SAMPLE)}})["records"]
    bad = dict(recs["DM_ORDER.BOOKING_ITEM"])
    bad["mapping"] = {"table_context": [], "columns": [dict(bad["mapping"]["columns"][0], kind="copied")]}
    (tmp_path / "bad.json").write_text(json.dumps(bad))
    main(["init"])
    with pytest.raises(SystemExit):
        main(["register", "bad.json"])
    assert "never edit scan.json by hand" in capsys.readouterr().err
    assert not (tmp_path / "records/DM_ORDER.BOOKING_ITEM/discovery.json").exists()
    main(["register", "records/DM_ORDER.BOOKING_ITEM/scan.json"])
    d = json.loads((tmp_path / "records/DM_ORDER.BOOKING_ITEM/discovery.json").read_text())
    assert "overrides_applied" not in d                     # register applies nothing of its own


def test_register_by_table_name_several_at_once(tmp_path, monkeypatch, capsys):
    from mig.cli import main
    from mig.state import State
    monkeypatch.chdir(tmp_path)
    _scan(tmp_path, {"src": {"path": str(SAMPLE)}})
    main(["init"])
    main(["register", "DM_ORDER.BOOKING_ITEM", "DM_LOYALTY.POINTS_LEDGER", "--wave", "2"])
    out = capsys.readouterr().out
    assert "flags for analyse to address: multiple_producers, incremental" in out
    st = State(tmp_path / "state.db")
    assert {r["object_id"]: (r["stage"], r["wave"]) for r in st.all_status()} == {
        "DM_ORDER.BOOKING_ITEM": ("discovered", 2), "DM_LOYALTY.POINTS_LEDGER": ("discovered", 2)}
    main(["register", "DM_ORDER.BOOKING_ITEM", "--wave", "3"])   # unchanged record: only the wave moves
    assert st.stage("DM_ORDER.BOOKING_ITEM") == "discovered"
    assert {r["object_id"]: r["wave"] for r in st.all_status()}["DM_ORDER.BOOKING_ITEM"] == 3
    with pytest.raises(SystemExit):
        main(["register", "REF.FX_RATE"])                       # no producer: no record
    assert "run /scan first" in capsys.readouterr().err


# --------------------------------------------------------------------------- mig correct and the hooks
def _workspace(tmp_path, monkeypatch):
    from mig.cli import main
    shutil.copytree(SAMPLE, tmp_path / "td")
    (tmp_path / "config.yaml").write_text(yaml.safe_dump({"repos": {"td": {"path": "td"}}}))
    monkeypatch.chdir(tmp_path)
    main(["init"]); main(["scan", "--as", "tester"])
    return main


def test_correct_previews_then_applies_with_author(tmp_path, monkeypatch, capsys):
    main = _workspace(tmp_path, monkeypatch)
    capsys.readouterr()
    args = ["correct", "REF.FX_RATE", "loaded_by", "treasury_fx_feed", "--reason", "loaded by the treasury feed",
            "--as", "ashok"]
    main(args)
    out = capsys.readouterr().out
    assert "writes: manual:treasury_fx_feed -> table:REF.FX_RATE" in out and "Nothing written" in out
    assert not (tmp_path / "overrides/overrides.yaml").exists()
    capsys.readouterr()
    main(args + ["--apply"])
    assert "ACTION NEEDED - CODE OWNER REVIEW" in capsys.readouterr().out
    data = yaml.safe_load((tmp_path / "overrides/overrides.yaml").read_text())
    assert data["edges"] == [{"producer": "treasury_fx_feed", "writes": "REF.FX_RATE", "author": "ashok",
                              "reason": "loaded by the treasury feed"}]
    main(["scan", "--as", "tester"])
    t = json.loads((tmp_path / "estate/graph.json").read_text())["tables"]["table:REF.FX_RATE"]
    assert t["producers"] == ["manual:treasury_fx_feed"]
    with pytest.raises(SystemExit):
        main(args + ["--apply"])                                     # same correction twice
    assert "already recorded" in capsys.readouterr().err


@pytest.mark.parametrize("args, message", [
    (["DM_MART.MEMBER_360", "change_level", "3"], "is not a correction"),
    (["DM_MART.MEMBER_360", "add_pii", "NAME"], "has no column NAME"),
    (["DM_MART.MEMBER_360", "add_pii", "FULL_NAME", "--reason", "pii"], "reason of at least"),
    (["DM_MART.MEMBER_360", "source"], "it is not a source"),
    (["DM_MART.MEMBER_360", "remove_reads", "REF.FX_RATE"], "nothing to remove"),
    (["REF.FX_RATE", "add_pii", "RATE_TO_BASE"], "has no producer"),
])
def test_correct_refuses(tmp_path, monkeypatch, capsys, args, message):
    main = _workspace(tmp_path, monkeypatch)
    if "--reason" not in args:
        args = args + ["--reason", "a reason with several words"]
    with pytest.raises(SystemExit):
        main(["correct", *args])
    assert message in capsys.readouterr().err
    assert not (tmp_path / "overrides/overrides.yaml").exists()


def _hook(name, payload):
    import subprocess
    p = subprocess.run(["python3", str(ROOT / ".claude/hooks" / name)], input=json.dumps(payload),
                       capture_output=True, text=True, env={"CLAUDE_PROJECT_DIR": str(ROOT), "PATH": "/usr/bin:/bin"})
    return p.returncode, p.stderr


@pytest.mark.parametrize("path, agent, blocked", [
    ("overrides/overrides.yaml", None, True),
    ("records/DM_MART.MEMBER_360/scan.json", None, True),
    ("estate/tables.csv", None, True),
    ("state.db", None, True),
    ("mig/cli.py", None, False),                                   # engineering work in the main session
    ("records/DM_MART.MEMBER_360/analysis.json", "designer", False),
    ("output/pyspark/X/job.py", "designer", True),
    ("output/pyspark/X/job.py", "converter", False),
    ("output/pyspark/X/review.json", "converter", True),
    ("output/pyspark/X/review.json", "reviewer", False),
    ("output/pyspark/X/reconciliation.json", "converter", True),
    ("output/pyspark/X/conversion_record.json", "converter", True),
    ("output/pyspark/X/coverage.json", "converter", False),
    ("exports/X/2026-12-01/teradata/_export_manifest.json", None, True),
    ("records/X/validation.yaml", None, False),
])
def test_path_hook(path, agent, blocked):
    payload = {"tool_input": {"file_path": str(ROOT / path)}}
    if agent:
        payload["agent_type"] = agent
    code, err = _hook("protect_paths.py", payload)
    assert (code == 2) == blocked, err


@pytest.mark.parametrize("cmd, blocked", [
    ("python -m mig approve DM_MART.MEMBER_360 --as owner", True),
    ("python -m mig record-review DM_MART.MEMBER_360 --as me", True),
    ("python -m mig check-review DM_MART.MEMBER_360", False),
    ("python -m mig override DM_MART.MEMBER_360 disposition=RETIRE", False),                        # preview
    ("python -m mig override DM_MART.MEMBER_360 disposition=RETIRE --as me --reason x --apply", True),
    ("sed -i 's/a/b/' overrides/overrides.yaml", True),
    ("echo x > records/DM_MART.MEMBER_360/scan.json", True),
    ("sqlite3 state.db \"UPDATE status SET stage='approved'\"", True),
    ("git push --force origin main", True),
    ("python -m mig correct DM_MART.MEMBER_360 add_pii FULL_NAME --reason 'name is pii' --apply", False),
    ("python -m mig scan --as ashok", False),
    ("python -m mig approve-validation DM_MART.MEMBER_360 --as owner", True),
    ("python -m mig validation DM_MART.MEMBER_360", False),
    ("rm -rf exports/DM_MART.MEMBER_360", True),
    ("cat overrides/overrides.yaml", False),
])
def test_bash_hook(cmd, blocked):
    code, err = _hook("guard_bash.py", {"tool_input": {"command": cmd}})
    assert (code == 2) == blocked, err



def test_every_producer_is_fully_described_in_multi_producer_records(tmp_path):
    """One rule for every per-producer field, so a field that forgets the other producers fails here."""
    r = _scan(tmp_path, {"src": {"path": str(SAMPLE)}})
    multi = {t: rec for t, rec in r["records"].items() if rec["other_producers"]}
    assert "DM_LOYALTY.POINTS_LEDGER" in multi
    for t, rec in multi.items():
        ids = [rec["producer"]["id"]] + [o["id"] for o in rec["other_producers"]]
        for o in rec["other_producers"]:
            assert o["type"] and o["chain"] and "job" in o["schedule"], (t, o["id"])
        code_kinds = {"bteq", "stored_procedure"}
        for pid in ids:
            kind = rec["producer"]["type"] if pid == rec["producer"]["id"] else \
                next(o["type"] for o in rec["other_producers"] if o["id"] == pid)
            if kind in code_kinds:
                assert any(s["producer"] == pid for s in rec["statements"]), (t, pid, "statements")
            if kind == "informatica":
                assert any(x["producer"] == pid for x in rec["transformations"]), (t, pid, "transformations")
            assert any(m["producer"] == pid for m in rec["mapping"]["columns"]), (t, pid, "mapping")
    led = multi["DM_LOYALTY.POINTS_LEDGER"]
    second = [s for s in led["statements"] if s["producer"] == "proc:DM_LOYALTY.SP_LOAD_POINTS_LEDGER"]
    assert {s["type"] for s in second} >= {"INSERT", "MERGE"}          # ledger insert and the POINTS_BALANCE merge



def test_register_on_a_fresh_clone_enters_the_workflow(tmp_path, monkeypatch, capsys):
    """discovery.json comes with the repository, state.db does not: registering must still add the table."""
    from mig.cli import main
    from mig.state import State
    monkeypatch.chdir(tmp_path)
    _scan(tmp_path, {"src": {"path": str(SAMPLE)}})
    main(["init"]); main(["register", "DM_ORDER.BOOKING_ITEM"])
    (tmp_path / "state.db").unlink()                       # someone else's clone: same files, no state
    main(["init"]); main(["register", "DM_ORDER.BOOKING_ITEM"])
    assert State(tmp_path / "state.db").stage("DM_ORDER.BOOKING_ITEM") == "discovered"
