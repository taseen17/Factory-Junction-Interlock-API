"""SQLite persistence: junction snapshots + append-only audit log.
State and the audit entries of one engine step are written in ONE transaction."""
from __future__ import annotations

import json
import sqlite3
import threading
from typing import Optional

SCHEMA = """
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS junctions (
    id TEXT PRIMARY KEY, name TEXT NOT NULL, config_json TEXT NOT NULL,
    state_json TEXT NOT NULL, updated_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS audit_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL NOT NULL, junction_id TEXT NOT NULL,
    event_type TEXT NOT NULL, direction TEXT, mode TEXT NOT NULL, details_json TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS ix_audit_junction ON audit_log(junction_id, id);
CREATE TRIGGER IF NOT EXISTS audit_no_update BEFORE UPDATE ON audit_log
    BEGIN SELECT RAISE(ABORT, 'audit_log is append-only'); END;
CREATE TRIGGER IF NOT EXISTS audit_no_delete BEFORE DELETE ON audit_log
    BEGIN SELECT RAISE(ABORT, 'audit_log is append-only'); END;
"""


class DuplicateJunction(Exception):
    pass


class Repository:
    def __init__(self, path: str):
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.lock = threading.Lock()
        with self.lock:
            self.conn.executescript(SCHEMA)

    def close(self):
        with self.lock:
            self.conn.close()

    def create_junction(self, jid: str, name: str, config: dict, state: dict, now: float):
        try:
            with self.lock, self.conn:
                self.conn.execute("INSERT INTO junctions VALUES (?,?,?,?,?)",
                                  (jid, name, json.dumps(config), json.dumps(state), now))
        except sqlite3.IntegrityError as exc:
            raise DuplicateJunction(jid) from exc

    def list_junctions(self) -> list[dict]:
        with self.lock:
            rows = self.conn.execute("SELECT * FROM junctions ORDER BY rowid").fetchall()
        return [{"id": r["id"], "name": r["name"], "config": json.loads(r["config_json"]),
                 "state": json.loads(r["state_json"])} for r in rows]

    def save(self, jid: str, state: dict, audits: list, now: float):
        rows = [(a.ts, a.junction_id, a.event_type, a.direction.value if a.direction else None,
                 a.mode.value, json.dumps(a.details, default=str)) for a in audits]
        with self.lock, self.conn:  # single transaction
            self.conn.execute("UPDATE junctions SET state_json=?, updated_at=? WHERE id=?",
                              (json.dumps(state), now, jid))
            self.conn.executemany(
                "INSERT INTO audit_log (ts, junction_id, event_type, direction, mode, details_json) "
                "VALUES (?,?,?,?,?,?)", rows)

    def history(self, jid: str, event_type: Optional[str] = None, direction: Optional[str] = None,
                mode: Optional[str] = None, since: Optional[float] = None, before_id: Optional[int] = None,
                limit: int = 100) -> list[dict]:
        q, args = "SELECT * FROM audit_log WHERE junction_id=?", [jid]
        for col, val in (("event_type", event_type), ("direction", direction), ("mode", mode)):
            if val:
                q += f" AND {col}=?"
                args.append(val)
        if since is not None:
            q += " AND ts>=?"
            args.append(since)
        if before_id is not None:
            q += " AND id<?"
            args.append(before_id)
        q += " ORDER BY id DESC LIMIT ?"
        args.append(limit)
        with self.lock:
            rows = self.conn.execute(q, args).fetchall()
        return [{"id": r["id"], "ts": r["ts"], "junction_id": r["junction_id"], "event_type": r["event_type"],
                 "direction": r["direction"], "mode": r["mode"], "details": json.loads(r["details_json"])}
                for r in rows]
