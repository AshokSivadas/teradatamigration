"""Expected Teradata output of DM_LOYALTY.POINTS_LEDGER for the showcase data.

NOT A TERADATA RUN. This is our reading of the two procedures, written out step by step with the
Teradata rules made explicit, so that every row can be checked by hand (README.md has the derivation
of each row). When a Teradata system is available, run the procedures on the same data instead
(teradata_seed.sql + the CALLs in README.md) and use `mig export`.

Teradata rules applied, each named where it is used:
  R1  NOT CASESPECIFIC columns compare, join, group and partition without regard to case.
  R2  CHAR(n) values are padded with spaces; trailing spaces are ignored in comparisons.
  R3  CAST(DECIMAL AS INTEGER) truncates the fraction (499.995 -> 499).
  R4  A NULL in an arithmetic expression gives NULL.
  R5  NOT EXISTS sees the ledger as it was before the INSERT ... SELECT started.
  R6  A NOT NULL violation fails the whole INSERT ... SELECT; SP_LOAD_POINTS_LEDGER's EXIT HANDLER
      catches it, logs FAILED and returns -1: none of that batch's rows are loaded, nothing raised.

Usage (repository root):  python showcase/points_ledger/reference_model.py
  writes showcase/points_ledger/expected/points_ledger_after_<run date>.csv
  and    showcase/points_ledger/teradata_seed.sql (the same input rows, for a real Teradata later)
"""
from __future__ import annotations

import csv
from datetime import date, timedelta
from decimal import ROUND_DOWN, Decimal
from pathlib import Path

HERE = Path(__file__).resolve().parent
COLUMNS = ["LEDGER_ID", "MEMBER_ID", "TXN_DATE", "TXN_TYPE", "POINTS", "SOURCE_SYSTEM", "SOURCE_REF", "LOAD_TS"]
MULTIPLIER = {"PLATINUM": Decimal("3.0"), "GOLD": Decimal("2.0"), "SILVER": Decimal("1.5")}


def ci(v: str | None) -> str | None:
    """R1 + R2: the value a NOT CASESPECIFIC character column is compared by."""
    return None if v is None else v.rstrip(" ").upper()


def read(table: str) -> list[dict]:
    with (HERE / "inputs" / f"{table}.csv").open(newline="", encoding="utf-8") as f:
        return [{k: (v if v != "" else None) for k, v in r.items()} for r in csv.DictReader(f)]


def accrue_flight_points(ledger: list[dict], run_date: date) -> list[dict]:
    """DM_LOYALTY.SP_ACCRUE_FLIGHT_POINTS(P_RUN_DATE), lines 16-46."""
    # Tier as of the RUN date (EFFECTIVE_DT <= P_RUN_DATE), latest EFFECTIVE_DT, then latest LOAD_TS.
    latest: dict[str, dict] = {}
    for t in read("ADS_DOMAIN.MEMBER_TIER_HIST"):
        if date.fromisoformat(t["EFFECTIVE_DT"]) > run_date:
            continue
        key = ci(t["MEMBER_ID"])                               # R1: PARTITION BY MEMBER_ID
        best = latest.get(key)
        if best is None or (t["EFFECTIVE_DT"], t["LOAD_TS"]) > (best["EFFECTIVE_DT"], best["LOAD_TS"]):
            latest[key] = t
    existing = {ci(r["LEDGER_ID"]) for r in ledger}                # R5
    out = []
    for b in read("DM_ORDER.BOOKING_ITEM"):
        if b["MEMBER_ID"] is None or date.fromisoformat(b["FLIGHT_DATE"]) != run_date - timedelta(days=1):
            continue
        ledger_id = "FLT-" + b["BOOKING_ITEM_ID"]
        if ci(ledger_id) in existing:
            continue
        tier = latest.get(ci(b["MEMBER_ID"]))                     # R1: LEFT JOIN ON MEMBER_ID
        mult = MULTIPLIER.get(ci(tier["TIER_CODE"]) if tier else None, Decimal("1.0"))   # R1 + R2
        fare = Decimal(b["FARE_AMOUNT"]) if b["FARE_AMOUNT"] is not None else None
        points = None if fare is None else int((fare * mult).to_integral_value(ROUND_DOWN))  # R3, R4
        out.append({"LEDGER_ID": ledger_id, "MEMBER_ID": b["MEMBER_ID"], "TXN_DATE": b["FLIGHT_DATE"],
                    "TXN_TYPE": "FLIGHT", "POINTS": points, "SOURCE_SYSTEM": "PSS",
                    "SOURCE_REF": b["BOOKING_ITEM_ID"], "LOAD_TS": None})
    return out


def load_points_ledger(ledger: list[dict], batch_id: str) -> list[dict]:
    """DM_LOYALTY.SP_LOAD_POINTS_LEDGER(P_BATCH_ID, ...), lines 87-107 (the ledger INSERT only)."""
    current = {ci(m["MEMBER_ID"]) for m in read("ADS_DOMAIN.MEMBER") if ci(m["IS_CURRENT"]) == "Y"}  # R1
    existing = {ci(r["LEDGER_ID"]) for r in ledger}                # R5
    out = []
    for t in read("LANDING.POINTS_TXN_RAW"):
        if t["BATCH_ID"] != batch_id or t["POINTS"] is None or ci(t["MEMBER_ID"]) not in current:
            continue
        ledger_id = "PTX-" + t["TXN_ID"]
        if ci(ledger_id) in existing:
            continue
        if t["TXN_TS"] is None:                                    # TXN_DATE is NOT NULL
            return []                                              # R6: the whole batch is lost
        txn_type = t["TXN_TYPE"].upper()
        points = abs(int(t["POINTS"]))
        out.append({"LEDGER_ID": ledger_id, "MEMBER_ID": t["MEMBER_ID"], "TXN_DATE": t["TXN_TS"][:10],
                    "TXN_TYPE": txn_type, "POINTS": -points if txn_type == "BURN" else points,
                    "SOURCE_SYSTEM": t["PARTNER_CODE"] or "LOYALTY", "SOURCE_REF": t["TXN_ID"],
                    "LOAD_TS": None})
    return out


def runs() -> list[tuple[date, str]]:
    with (HERE / "inputs" / "runs.csv").open(newline="", encoding="utf-8") as f:
        return [(date.fromisoformat(r["RUN_DATE"]), r["BATCH_ID"]) for r in csv.DictReader(f)]


def expected() -> dict[str, list[dict]]:
    """Ledger after each run date. Both Azkaban jobs run once per date; the ledger is cumulative."""
    ledger: list[dict] = []
    after = {}
    for run_date, batch in runs():
        ledger = ledger + accrue_flight_points(ledger, run_date)
        ledger = ledger + load_points_ledger(ledger, batch)
        after[run_date.isoformat()] = sorted(ledger, key=lambda r: r["LEDGER_ID"])
    return after


DATE_COLS = {"FLIGHT_DATE", "EFFECTIVE_DT", "JOIN_DATE", "VALID_FROM", "VALID_TO"}
NUMBER_COLS = {"FARE_AMOUNT", "POINTS", "BATCH_ID"}
TABLES = ["DM_ORDER.BOOKING_ITEM", "ADS_DOMAIN.MEMBER_TIER_HIST", "ADS_DOMAIN.MEMBER", "LANDING.POINTS_TXN_RAW"]


def literal(col: str, v: str | None) -> str:
    if v is None:
        return "NULL"
    if col in DATE_COLS:
        return f"DATE '{v}'"
    if col.endswith("_TS"):
        return f"TIMESTAMP '{v}'"
    if col in NUMBER_COLS:
        return v
    return "'" + v.replace("'", "''") + "'"


def seed_sql() -> str:
    lines = ["-- Showcase input rows for DM_LOYALTY.POINTS_LEDGER. Generated from inputs/*.csv by",
             "-- reference_model.py; do not edit by hand. Load after the DDL of teradata-informatica-repo.", ""]
    for table in TABLES:
        with (HERE / "inputs" / f"{table}.csv").open(newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for r in reader:
                cols = reader.fieldnames
                values = ", ".join(literal(c, r[c] if r[c] != "" else None) for c in cols)
                lines.append(f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({values});")
        lines.append("")
    return "\n".join(lines)


def write() -> None:
    (HERE / "teradata_seed.sql").write_text(seed_sql(), encoding="utf-8")
    out = HERE / "expected"
    out.mkdir(exist_ok=True)
    for d, rows in expected().items():
        with (out / f"points_ledger_after_{d}.csv").open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, COLUMNS, lineterminator="\n")
            w.writeheader()
            w.writerows([{k: ("" if r[k] is None else r[k]) for k in COLUMNS} for r in rows])


if __name__ == "__main__":
    write()
