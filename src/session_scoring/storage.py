"""Durable producer checkpoints and idempotent SQLite terminal outcomes."""

from __future__ import annotations

from contextlib import contextmanager
import json
from pathlib import Path
import sqlite3

from .contracts import IDConflict, utc_now


def connect(path, readonly=False):
    path = Path(path)
    if readonly:
        db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=5)
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(path, timeout=5)
        db.execute("PRAGMA journal_mode=DELETE")
        db.execute("PRAGMA synchronous=FULL")
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA busy_timeout=5000")
    return db


class ProducerState:
    def __init__(self, state_dir):
        self.db = connect(Path(state_dir) / "producer_state.sqlite")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS runs (
                run_id TEXT PRIMARY KEY, manifest TEXT NOT NULL,
                checkpoint INTEGER NOT NULL DEFAULT 0, producer_complete INTEGER NOT NULL DEFAULT 0,
                started_at TEXT NOT NULL, completed_at TEXT);
            CREATE TABLE IF NOT EXISTS published (
                run_id TEXT NOT NULL, source_row INTEGER NOT NULL,
                event_id TEXT NOT NULL, ingested_at TEXT NOT NULL,
                PRIMARY KEY(run_id, source_row));
        """)

    def start(self, manifest):
        row = self.db.execute("SELECT * FROM runs WHERE run_id=?", (manifest["run_id"],)).fetchone()
        if row:
            if json.loads(row["manifest"]) != manifest:
                raise ValueError("Resume requires identical source, model, replay config and limits; use a new RUN_ID")
            return dict(row)
        with self.db:
            self.db.execute("INSERT INTO runs(run_id,manifest,started_at) VALUES(?,?,?)",
                            (manifest["run_id"], json.dumps(manifest, sort_keys=True), utc_now()))
        return self.get(manifest["run_id"])

    def get(self, run_id):
        return dict(self.db.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone())

    def confirm(self, message):
        run_id = message["run_id"]
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO published VALUES(?,?,?,?)",
                            (run_id, message["source_row"], message["event_id"], message["ingested_at"]))
            checkpoint = self.get(run_id)["checkpoint"]
            rows = self.db.execute("SELECT source_row FROM published WHERE run_id=? AND source_row>? ORDER BY source_row", (run_id, checkpoint))
            for row in rows:
                if row[0] != checkpoint + 1:
                    break
                checkpoint = row[0]
            self.db.execute("UPDATE runs SET checkpoint=? WHERE run_id=?", (checkpoint, run_id))
        return checkpoint

    def complete(self, run_id, total):
        if self.get(run_id)["checkpoint"] != total:
            raise ValueError("Cannot complete producer before all contiguous confirms")
        with self.db:
            self.db.execute("UPDATE runs SET producer_complete=1, completed_at=? WHERE run_id=?", (utc_now(), run_id))

    def close(self):
        self.db.close()


def producer_run(state_dir, run_id):
    db = connect(Path(state_dir) / "producer_state.sqlite", readonly=True)
    try:
        row = db.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
        if row is None:
            raise ValueError(f"Unknown run {run_id}")
        result = dict(row)
        result["manifest"] = json.loads(result["manifest"])
        return result
    finally:
        db.close()


class Results:
    def __init__(self, state_dir):
        self.db = connect(Path(state_dir) / "results.sqlite")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS runs(run_id TEXT PRIMARY KEY, manifest TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS outcomes (
                run_id TEXT NOT NULL, event_id TEXT NOT NULL, model_sha256 TEXT NOT NULL,
                source_row INTEGER, session_id TEXT, payload_sha256 TEXT NOT NULL,
                status TEXT NOT NULL CHECK(status IN ('scored','scored_degraded','rejected')),
                risk_score REAL, committed_at TEXT NOT NULL, data TEXT NOT NULL,
                PRIMARY KEY(run_id,event_id,model_sha256), UNIQUE(run_id,session_id,model_sha256));
            CREATE TABLE IF NOT EXISTS conflicts (
                run_id TEXT, event_id TEXT, detail TEXT NOT NULL, created_at TEXT NOT NULL);
        """)

    def register(self, manifest):
        encoded = json.dumps(manifest, sort_keys=True)
        old = self.db.execute("SELECT manifest FROM runs WHERE run_id=?", (manifest["run_id"],)).fetchone()
        if old and old[0] != encoded:
            raise IDConflict("Run manifest changed")
        if not old:
            with self.db:
                self.db.execute("INSERT INTO runs VALUES(?,?)", (manifest["run_id"], encoded))

    def conflict(self, record, detail):
        with self.db:
            self.db.execute("INSERT INTO conflicts VALUES(?,?,?,?)",
                            (record["run_id"], record["event_id"], detail[:500], utc_now()))
        raise IDConflict(detail)

    def existing(self, record):
        row = self.db.execute("SELECT data,payload_sha256 FROM outcomes WHERE run_id=? AND event_id=? AND model_sha256=?",
                              (record["run_id"], record["event_id"], record["model_sha256"])).fetchone()
        if row:
            if row["payload_sha256"] != record["payload_sha256"]:
                self.conflict(record, "Same event_id has different payload checksum")
            return json.loads(row["data"])
        return None

    def commit(self, record):
        previous = self.existing(record)
        if previous:
            return previous, False
        record = dict(record, committed_at=utc_now())
        try:
            with self.db:
                self.db.execute("INSERT INTO outcomes VALUES(?,?,?,?,?,?,?,?,?,?)", (
                    record["run_id"], record["event_id"], record["model_sha256"], record.get("source_row"),
                    record.get("session_id"), record["payload_sha256"], record["status"], record.get("risk_score"),
                    record["committed_at"], json.dumps(record, allow_nan=False),
                ))
        except sqlite3.IntegrityError as exc:
            self.conflict(record, f"Conflicting session identity: {exc}")
        return record, True

    def close(self):
        self.db.close()


def read_outcomes(state_dir, run_id):
    path = Path(state_dir) / "results.sqlite"
    if not path.exists():
        return []
    db = connect(path, readonly=True)
    try:
        return [json.loads(row[0]) for row in db.execute(
            "SELECT data FROM outcomes WHERE run_id=? ORDER BY source_row,event_id", (run_id,))]
    finally:
        db.close()


def run_progress(state_dir, run_id):
    run = producer_run(state_dir, run_id)
    counts = dict.fromkeys(["scored", "scored_degraded", "rejected"], 0)
    path = Path(state_dir) / "results.sqlite"
    if path.exists():
        db = connect(path, readonly=True)
        try:
            counts.update({row[0]: row[1] for row in db.execute(
                "SELECT status,COUNT(*) FROM outcomes WHERE run_id=? GROUP BY status", (run_id,))})
        finally:
            db.close()
    return {"run_id": run_id, "producer_complete": bool(run["producer_complete"]),
            "checkpoint": run["checkpoint"], "total": run["manifest"]["total_records"],
            "pending": run["manifest"]["total_records"] - sum(counts.values()), **counts}
