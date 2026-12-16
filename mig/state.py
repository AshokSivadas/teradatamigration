"""State store for the migration accelerator.

Four tables:
  decisions  - insert-only history of every proposal, approval, rejection and override
  status     - the current step of each table
  owners     - which person may approve tables in each data domain
  scans      - one row per estate scan: who ran it, which commits it read, what changed

SQLite is used for the demo. The same schema works on PostgreSQL in production.
"""
from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path

STAGES = [
    "discovered",
    "analysed",
    "approved",
    "converted",
    "reviewed",
    "in_parallel_run",
    "reconciled",
    "cut_over",
    "decommissioned",
]

SCHEMA = """
CREATE TABLE IF NOT EXISTS decisions (
  decision_id   INTEGER PRIMARY KEY AUTOINCREMENT,
  object_id     TEXT NOT NULL,
  analysis_hash TEXT NOT NULL,
  disposition   TEXT,
  status        TEXT NOT NULL CHECK (status IN ('proposed','approved','rejected','overridden')),
  actor         TEXT NOT NULL,
  actor_role    TEXT NOT NULL CHECK (actor_role IN ('agent','engineer','owner','coordinator')),
  reason        TEXT,
  created_at    TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS status (
  object_id  TEXT PRIMARY KEY,
  stage      TEXT NOT NULL,
  assignee   TEXT,
  wave       INTEGER,
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS scans (
  scan_id     INTEGER PRIMARY KEY AUTOINCREMENT,
  actor       TEXT NOT NULL,
  repos       TEXT NOT NULL,          -- JSON {repo: commit}
  tables      INTEGER NOT NULL,
  records     INTEGER NOT NULL,
  changed     TEXT NOT NULL,          -- JSON list of tables whose record changed
  created_at  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS owners (
  domain   TEXT PRIMARY KEY,
  approver TEXT NOT NULL
);
-- Decisions are history: block edits and deletes.
CREATE TRIGGER IF NOT EXISTS decisions_no_update BEFORE UPDATE ON decisions
BEGIN SELECT RAISE(ABORT, 'decisions are insert-only'); END;
CREATE TRIGGER IF NOT EXISTS decisions_no_delete BEFORE DELETE ON decisions
BEGIN SELECT RAISE(ABORT, 'decisions are insert-only'); END;
"""


class GateError(Exception):
    """Raised when a step is not allowed in the table's current state."""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def domain_of(object_id: str) -> str:
    """DM_DOMAIN.BOOKING_ITEM_MEMBER_ATTR -> DM_DOMAIN"""
    return object_id.split(".", 1)[0]


class State:
    def __init__(self, path: str | Path):
        self.conn = sqlite3.connect(str(path))
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(SCHEMA)

    # ---------- owners ----------
    def set_owner(self, domain: str, approver: str) -> None:
        self.conn.execute(
            "INSERT INTO owners(domain, approver) VALUES(?, ?) "
            "ON CONFLICT(domain) DO UPDATE SET approver = excluded.approver",
            (domain, approver),
        )
        self.conn.commit()

    def owner_of(self, object_id: str) -> str | None:
        row = self.conn.execute(
            "SELECT approver FROM owners WHERE domain = ?", (domain_of(object_id),)
        ).fetchone()
        return row["approver"] if row else None

    # ---------- status ----------
    def stage(self, object_id: str) -> str | None:
        row = self.conn.execute(
            "SELECT stage FROM status WHERE object_id = ?", (object_id,)
        ).fetchone()
        return row["stage"] if row else None

    def set_stage(self, object_id: str, stage: str, assignee: str | None = None,
                  wave: int | None = None) -> None:
        if stage not in STAGES:
            raise ValueError(f"unknown stage {stage}")
        self.conn.execute(
            "INSERT INTO status(object_id, stage, assignee, wave, updated_at) "
            "VALUES(?, ?, ?, ?, ?) ON CONFLICT(object_id) DO UPDATE SET "
            "stage = excluded.stage, "
            "assignee = COALESCE(excluded.assignee, status.assignee), "
            "wave = COALESCE(excluded.wave, status.wave), "
            "updated_at = excluded.updated_at",
            (object_id, stage, assignee, wave, _now()),
        )
        self.conn.commit()

    def require_stage(self, object_id: str, allowed: list[str]) -> str:
        current = self.stage(object_id)
        if current not in allowed:
            raise GateError(
                f"{object_id} is at stage '{current}'; this step needs one of {allowed}"
            )
        return current

    def all_status(self, wave: int | None = None) -> list[sqlite3.Row]:
        if wave is None:
            return list(self.conn.execute("SELECT * FROM status ORDER BY object_id"))
        return list(self.conn.execute(
            "SELECT * FROM status WHERE wave = ? ORDER BY object_id", (wave,)))

    # ---------- scans ----------
    def add_scan(self, actor: str, repos: dict, tables: int, records: int, changed: list[str]) -> int:
        import json
        cur = self.conn.execute(
            "INSERT INTO scans(actor, repos, tables, records, changed, created_at) VALUES(?, ?, ?, ?, ?, ?)",
            (actor, json.dumps(repos, sort_keys=True), tables, records, json.dumps(changed), _now()))
        self.conn.commit()
        return int(cur.lastrowid)

    def scans(self) -> list[sqlite3.Row]:
        return list(self.conn.execute("SELECT * FROM scans ORDER BY scan_id"))

    # ---------- decisions ----------
    def add_decision(self, object_id: str, analysis_hash: str, status: str, actor: str,
                     actor_role: str, disposition: str | None = None,
                     reason: str | None = None) -> int:
        cur = self.conn.execute(
            "INSERT INTO decisions(object_id, analysis_hash, disposition, status, actor, "
            "actor_role, reason, created_at) VALUES(?, ?, ?, ?, ?, ?, ?, ?)",
            (object_id, analysis_hash, disposition, status, actor, actor_role, reason, _now()),
        )
        self.conn.commit()
        return int(cur.lastrowid)

    def latest_decision(self, object_id: str) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM decisions WHERE object_id = ? ORDER BY decision_id DESC LIMIT 1",
            (object_id,),
        ).fetchone()

    def history(self, object_id: str) -> list[sqlite3.Row]:
        return list(self.conn.execute(
            "SELECT * FROM decisions WHERE object_id = ? ORDER BY decision_id", (object_id,)))

    def require_approval(self, object_id: str, current_hash: str) -> sqlite3.Row:
        """The core gate: convert only if the latest decision is an approval of THIS analysis."""
        d = self.latest_decision(object_id)
        if d is None or d["status"] != "approved":
            raise GateError(f"{object_id} has no approval; latest decision: "
                            f"{d['status'] if d else 'none'}")
        if d["analysis_hash"] != current_hash:
            raise GateError(f"{object_id} was approved for analysis {d['analysis_hash'][:19]}, "
                            f"but the current analysis is {current_hash[:19]}: approval needed again")
        return d
