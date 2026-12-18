"""The showcase data stays consistent: expected files and seed SQL match the inputs."""
import csv
import importlib.util
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent / "showcase" / "points_ledger"
spec = importlib.util.spec_from_file_location("reference_model", HERE / "reference_model.py")
rm = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rm)


def read(path):
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def test_expected_files_match_the_reference_reading():
    for d, rows in rm.expected().items():
        committed = read(HERE / "expected" / f"points_ledger_after_{d}.csv")
        assert committed == [{k: ("" if r[k] is None else str(r[k])) for k in rm.COLUMNS} for r in rows], d


def test_seed_sql_matches_the_inputs():
    assert (HERE / "teradata_seed.sql").read_text(encoding="utf-8") == rm.seed_sql()


def test_the_runs_described_in_the_readme():
    after = rm.expected()
    assert [len(after[d]) for d in sorted(after)] == [7, 12, 16, 17]
    last = {r["LEDGER_ID"]: r for r in after["2026-12-19"]}
    assert last["FLT-BI1005"]["POINTS"] == 499                      # truncation, not rounding
    assert last["FLT-BI1007"]["POINTS"] is None                     # NULL fare
    assert last["FLT-BI1006"]["POINTS"] == 900                      # tier on the run date
    assert last["PTX-TX5006"]["POINTS"] == 40                       # ABS of a negative EARN
    assert "PTX-tx5001" not in last and "PTX-TX5011" not in last    # NOT EXISTS by case; batch 104 lost
