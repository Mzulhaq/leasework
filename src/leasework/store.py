"""Short SQLite transactions coordinate independent local processes."""

import json
import re
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from uuid import UUID, uuid4

STATES = ("queued", "running", "succeeded", "dead", "cancelled")
DDL = (
    """CREATE TABLE IF NOT EXISTS jobs (
        id TEXT PRIMARY KEY, idempotency_key TEXT NOT NULL UNIQUE,
        payload_json TEXT NOT NULL, state TEXT NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL,
        available_at_ms INTEGER NOT NULL, lease_token TEXT, lease_until_ms INTEGER,
        result_json TEXT, error_code TEXT, created_at_ms INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL,
        CHECK(state IN ('queued','running','succeeded','dead','cancelled')),
        CHECK(max_attempts BETWEEN 1 AND 5 AND attempts BETWEEN 0 AND max_attempts),
        CHECK((state='running' AND lease_token IS NOT NULL AND lease_until_ms IS NOT NULL)
          OR (state!='running' AND lease_token IS NULL AND lease_until_ms IS NULL)),
        CHECK((state='succeeded' AND result_json IS NOT NULL)
          OR (state!='succeeded' AND result_json IS NULL)))""",
    """CREATE TABLE IF NOT EXISTS events (
        id INTEGER PRIMARY KEY, job_id TEXT NOT NULL REFERENCES jobs(id),
        attempt INTEGER NOT NULL, event TEXT NOT NULL, code TEXT, at_ms INTEGER NOT NULL)""",
    "CREATE INDEX IF NOT EXISTS jobs_due ON jobs(state,available_at_ms,created_at_ms,id)",
    "CREATE INDEX IF NOT EXISTS jobs_expiry ON jobs(state,lease_until_ms,id)",
    "CREATE INDEX IF NOT EXISTS events_job ON events(job_id,id)",
)


class DomainError(Exception):
    def __init__(self, status, code):
        super().__init__(code)
        self.status, self.code = status, code


def normalize(payload):
    if not isinstance(payload, dict) or set(payload) - {"kind", "values", "max_attempts"}:
        raise DomainError(422, "invalid_job")
    values = payload.get("values")
    attempts = payload.get("max_attempts", 3)
    if (
        payload.get("kind") != "summary"
        or not isinstance(values, list)
        or not 1 <= len(values) <= 1000
        or any(type(value) is not int or not -1_000_000 <= value <= 1_000_000 for value in values)
        or type(attempts) is not int
        or not 1 <= attempts <= 5
    ):
        raise DomainError(422, "invalid_job")
    return {"kind": "summary", "values": values, "max_attempts": attempts}


def _identifier(value):
    try:
        if not isinstance(value, str) or len(value) != 36 or str(UUID(value)) != value:
            raise ValueError
    except ValueError:
        raise DomainError(404, "job_not_found") from None


def _view(row):
    return {
        key: row[key]
        for key in (
            "id",
            "state",
            "attempts",
            "max_attempts",
            "available_at_ms",
            "lease_until_ms",
            "error_code",
            "created_at_ms",
            "updated_at_ms",
        )
    } | {
        "payload": json.loads(row["payload_json"]),
        "result": json.loads(row["result_json"]) if row["result_json"] else None,
    }


class Database:
    def __init__(self, path, clock=None):
        if not str(path).strip() or str(path) == ":memory:" or str(path).startswith("file:"):
            raise DomainError(400, "invalid_database_path")
        self.path = Path(path).resolve()
        self.clock = clock

    @contextmanager
    def _tx(self, write=False, require_schema=True):
        conn = sqlite3.connect(self.path, timeout=5, isolation_level=None)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            if require_schema and conn.execute("PRAGMA user_version").fetchone()[0] != 1:
                raise DomainError(503, "schema_unavailable")
            yield conn
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _now(self, conn):
        if self.clock is not None:
            return self.clock()
        return conn.execute("""SELECT CAST(strftime('%s','now') AS INTEGER)*1000
            + CAST(substr(strftime('%f','now'),4,3) AS INTEGER)""").fetchone()[0]

    def initialize(self):
        with self._tx(write=True, require_schema=False) as conn:
            version = conn.execute("PRAGMA user_version").fetchone()[0]
            if version not in (0, 1):
                raise DomainError(503, "schema_unavailable")
            if (
                version == 0
                and conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name IN ('jobs','events')"
                ).fetchone()
            ):
                raise DomainError(503, "schema_unavailable")
            for statement in DDL:
                conn.execute(statement)
            conn.execute("PRAGMA user_version=1")

    def health(self):
        with self._tx() as conn:
            conn.execute("SELECT id FROM jobs LIMIT 1").fetchone()
        return {"status": "ok", "schema_version": 1}

    def _event(self, conn, job_id, attempt, event, now, code=None):
        conn.execute(
            "INSERT INTO events(job_id,attempt,event,code,at_ms) VALUES(?,?,?,?,?)",
            (job_id, attempt, event, code, now),
        )

    def submit(self, key, payload):
        if not isinstance(key, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", key):
            raise DomainError(422, "invalid_idempotency_key")
        payload = normalize(payload)
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        with self._tx(write=True) as conn:
            row = conn.execute("SELECT * FROM jobs WHERE idempotency_key=?", (key,)).fetchone()
            if row:
                if row["payload_json"] != canonical:
                    raise DomainError(409, "idempotency_conflict")
                return _view(row), True
            now, job_id = self._now(conn), str(uuid4())
            conn.execute(
                """INSERT INTO jobs(id,idempotency_key,payload_json,state,max_attempts,
                available_at_ms,created_at_ms,updated_at_ms) VALUES(?,?,?,'queued',?,?,?,?)""",
                (job_id, key, canonical, payload["max_attempts"], now, now, now),
            )
            self._event(conn, job_id, 0, "submitted", now)
            return _view(conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()), False

    def get(self, job_id):
        _identifier(job_id)
        with self._tx() as conn:
            row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            if row is None:
                raise DomainError(404, "job_not_found")
            return _view(row)
