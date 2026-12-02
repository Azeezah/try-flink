"""One summary per run, video and event-time minute. Raw clicks are never stored."""
import sqlite3
import threading
import time
from contextlib import closing
from pathlib import Path


SCHEMA = """
CREATE TABLE IF NOT EXISTS run (id TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS planned (minute INTEGER PRIMARY KEY, finished INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS windows (
    minute INTEGER, video TEXT, clicks INTEGER, outputs INTEGER, late INTEGER,
    first_ms INTEGER, last_ms INTEGER, fired_ms INTEGER, fingerprint INTEGER,
    PRIMARY KEY (minute, video)
) WITHOUT ROWID;
"""


def event_fingerprint(event_id):
    """Murmur3 fmix32. Sum these per group to compare unordered event IDs."""
    mask = 0xffffffff
    value = event_id & mask
    value = ((value ^ (value >> 16)) * 0x85ebca6b) & mask
    value = ((value ^ (value >> 13)) * 0xc2b2ae35) & mask
    return value ^ (value >> 16)


class WindowAudit:
    """Single writer, batched transactions. Keep only the newest simulator run."""
    def __init__(self, path):
        self.lock = threading.RLock()
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.executescript(SCHEMA)
        # Earlier runs stored counts before the event-ID checksum was introduced.
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            columns = {row[1] for row in self.db.execute("PRAGMA table_info(windows)")}
            if "fingerprint" not in columns:
                self.db.execute("ALTER TABLE windows ADD COLUMN fingerprint INTEGER")
        current = self.db.execute("SELECT id FROM run").fetchone()
        self.run = current[0] if current else ""
        self.pending = {}
        self.last_flush = time.monotonic()

    def begin(self, run):
        with self.lock:
            if run > self.run:
                self.pending.clear()
                with self.db:
                    self.db.execute("DELETE FROM planned")
                    self.db.execute("DELETE FROM windows")
                    self.db.execute("DELETE FROM run")
                    self.db.execute("INSERT INTO run VALUES (?)", (run,))
                self.run = run
            return run == self.run

    def plan(self, minutes):
        with self.lock, self.db:
            self.db.executemany("INSERT INTO planned(minute) VALUES (?)", ((m,) for m in minutes))

    def finish_minute(self, minute):
        with self.lock, self.db:
            self.flush()
            self.db.execute("UPDATE planned SET finished=1 WHERE minute=?", (minute,))

    def record(self, run, minute, video, clicks, outputs, late, stamp, fired=0, fingerprint=0):
        with self.lock:
            if run != self.run and not self.begin(run):
                return
            key = (minute, video)
            row = self.pending.setdefault(key, [0, 0, 0, stamp, stamp, 0, 0])
            row[0] += clicks
            row[1] += outputs
            row[2] += late
            row[3] = min(row[3], stamp)
            row[4] = max(row[4], stamp)
            row[5] = max(row[5], fired)
            row[6] = (row[6] + fingerprint) & 0xffffffff
            if len(self.pending) >= 512 or time.monotonic() - self.last_flush >= 0.25:
                self.flush()

    def flush(self):
        with self.lock, self.db:
            self.db.executemany("""
                INSERT INTO windows (minute, video, clicks, outputs, late, first_ms, last_ms, fired_ms, fingerprint)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(minute, video) DO UPDATE SET
                clicks=clicks+excluded.clicks, outputs=outputs+excluded.outputs,
                late=late+excluded.late, first_ms=min(first_ms,excluded.first_ms),
                last_ms=max(last_ms,excluded.last_ms), fired_ms=max(fired_ms,excluded.fired_ms),
                fingerprint=(fingerprint+excluded.fingerprint) & 4294967295
            """, ((*key, *values) for key, values in self.pending.items()))
            self.pending.clear()
            self.last_flush = time.monotonic()


def read_minute(path, minute=None, before=None):
    """Read the run and the selected minute in the same snapshot."""
    if not Path(path).is_file():
        return {}
    with closing(sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")
        run = db.execute("SELECT id FROM run").fetchone()
        if not run:
            return {}
        if minute is None:
            limit = before if before is not None else 2**63 - 1
            minute = db.execute("SELECT max(minute) FROM windows WHERE minute <= ?", (limit,)).fetchone()[0]
        rows = db.execute("SELECT * FROM windows WHERE minute=? ORDER BY video", (minute,))
        planned = db.execute("SELECT finished FROM planned WHERE minute=?", (minute,)).fetchone()
        complete = bool(planned[0]) if planned else bool(db.execute("SELECT 1 FROM planned LIMIT 1").fetchone())
        return {"run": run[0], "input_complete": complete, "minute": minute, "rows": [dict(row) for row in rows]}


def read_minute_bounds(path):
    """Return the first and last event minutes planned or observed in this run."""
    if not Path(path).is_file():
        return {"min": None, "max": None}
    with closing(sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True)) as db:
        row = db.execute("""
            SELECT min(minute), max(minute) FROM (
                SELECT minute FROM planned UNION ALL SELECT minute FROM windows
            )
        """).fetchone()
        return {"min": row[0], "max": row[1]}
