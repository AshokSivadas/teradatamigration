"""The validation file: drafted from discovery, checked before it can be approved or used."""
import copy
import json
from pathlib import Path

import pytest
import yaml

from mig import validation

REPO = Path(__file__).resolve().parent.parent
LEDGER = "DM_LOYALTY.POINTS_LEDGER"
FIXTURE = "DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR"


def disc(table):
    base = REPO / "records" if table == LEDGER else REPO / "tests" / "fixtures" / "records"
    return json.loads((base / table / "discovery.json").read_text())


def test_draft_for_two_producers_proposes_a_segment_per_producer_and_ignores_clock_columns():
    v = validation.draft(disc(LEDGER))
    assert v["keys"] == []                                  # a person names the key
    assert v["segments"] == [
        {"name": "sp_accrue_flight_points", "column": "LEDGER_ID", "prefix": "FLT-"},
        {"name": "sp_load_points_ledger", "column": "LEDGER_ID", "prefix": "PTX-"}]
    assert [e["column"] for e in v["ignore"]] == ["LOAD_TS"]
    assert "CURRENT_TIMESTAMP(0)" in v["ignore"][0]["reason"]


def test_draft_is_deterministic_and_renders_to_the_same_yaml():
    d = disc(LEDGER)
    assert validation.render(validation.draft(d)) == validation.render(validation.draft(d))
    assert yaml.safe_load(validation.render(validation.draft(d))) == validation.draft(d)


def test_draft_needs_keys_before_it_passes():
    d = disc(LEDGER)
    v = validation.draft(d)
    assert validation.check(v, d, LEDGER) == ["keys: name the column(s) that identify a row"]
    v["keys"] = ["LEDGER_ID"]
    assert validation.check(v, d, LEDGER) == []


def test_single_producer_gets_no_segments_and_current_date_is_ignored():
    v = validation.draft(disc(FIXTURE))
    assert v["segments"] == []
    assert [e["column"] for e in v["ignore"]] == ["LOAD_DT"]


GOOD = {"table": LEDGER, "keys": ["LEDGER_ID"], "scope": None, "segments": [],
        "ignore": [{"column": "LOAD_TS", "reason": "set from the clock at load time"}], "tolerances": {}}


@pytest.mark.parametrize("change, message", [
    (lambda v: v.update(keys=["NOPE"]), "keys: NOPE is not a column"),
    (lambda v: v.update(table="X.Y"), "table is 'X.Y'"),
    (lambda v: v.update(extra=1), "unknown section 'extra'"),
    (lambda v: v["ignore"].append({"column": "LEDGER_ID", "reason": "x" * 20}), "a key cannot be left out"),
    (lambda v: v["ignore"].append({"column": "POINTS", "reason": "noise"}), "needs a reason of at least"),
    (lambda v: v["ignore"].append({"column": "POINTS"}), "needs exactly 'column' and 'reason'"),
    (lambda v: v.update(tolerances={"MEMBER_ID": 1}), "not numeric"),
    (lambda v: v.update(tolerances={"POINTS": -1}), "a number of 0 or more"),
    (lambda v: v.update(tolerances={"LOAD_TS": 1}), "not numeric"),
    (lambda v: v.update(segments=[{"name": "flt", "column": "MEMBER_ID", "prefix": "FLT-"}]), "must be a key column"),
    (lambda v: v.update(segments=[{"name": "Flight", "column": "LEDGER_ID", "prefix": "FLT-"}]), "lowercase"),
    (lambda v: v.update(segments=[{"name": "a", "column": "LEDGER_ID", "prefix": "F"},
                                  {"name": "a", "column": "LEDGER_ID", "prefix": "P"}]), "used twice"),
    (lambda v: v.update(scope="TXN_DATE = DATE '{run_date}'; DROP TABLE X"), "no ';' or comments"),
    (lambda v: v.update(scope="NOPE = 1"), "scope: NOPE is not a column"),
    (lambda v: v.update(scope="TXN_DATE IN (SELECT D FROM T)"), "no subqueries"),
    (lambda v: v.update(scope="TXN_DATE = '{other}'"), "only placeholder allowed"),
])
def test_check_refuses(change, message):
    v = copy.deepcopy(GOOD)
    change(v)
    problems = validation.check(v, disc(LEDGER), LEDGER)
    assert any(message in p for p in problems), problems


def test_a_valid_scope_and_tolerance_pass():
    v = copy.deepcopy(GOOD)
    v.update(scope="TXN_DATE = DATE '{run_date}'", tolerances={"POINTS": 0})
    assert validation.check(v, disc(LEDGER), LEDGER) == []
    assert validation.scope_for(v, "2026-12-01") == "TXN_DATE = DATE '2026-12-01'"
