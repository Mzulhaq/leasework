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


def _integer(value, low, high, code):
    if type(value) is not int or not low <= value <= high:
        raise DomainError(422, code)


def _result(value):
    if not isinstance(value, dict) or set(value) != {"count", "sum", "min", "max"}:
        raise DomainError(422, "invalid_result")
    if any(type(number) is not int for number in value.values()):
        raise DomainError(422, "invalid_result")
    if not (
        1 <= value["count"] <= 1000
        and -1_000_000 <= value["min"] <= value["max"] <= 1_000_000
        and value["count"] * value["min"] <= value["sum"] <= value["count"] * value["max"]
    ):
        raise DomainError(422, "invalid_result")
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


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

    def metrics(self):
        with self._tx() as conn:
            counts = dict.fromkeys(STATES, 0)
            attempts = 0
            for row in conn.execute(
                "SELECT state,COUNT(*) AS n,SUM(attempts) AS a FROM jobs GROUP BY state"
            ):
                counts[row["state"]] = row["n"]
                attempts += row["a"]
            events = conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
            return {"jobs": counts, "attempts": attempts, "events": events}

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

    def events(self, job_id):
        _identifier(job_id)
        with self._tx() as conn:
            if conn.execute("SELECT 1 FROM jobs WHERE id=?", (job_id,)).fetchone() is None:
                raise DomainError(404, "job_not_found")
            # At most 12 transitions are possible with the five-attempt limit.
            return [
                dict(row)
                for row in conn.execute(
                    "SELECT id,attempt,event,code,at_ms FROM events "
                    "WHERE job_id=? ORDER BY id LIMIT 100",
                    (job_id,),
                )
            ]

    def claim(self, lease_ms=10_000):
        _integer(lease_ms, 1000, 60_000, "invalid_lease_duration")
        with self._tx(write=True) as conn:
            now = self._now(conn)
            row = conn.execute(
                """SELECT * FROM jobs WHERE state='queued' AND available_at_ms<=?
                AND attempts<max_attempts ORDER BY created_at_ms,id LIMIT 1""",
                (now,),
            ).fetchone()
            if row is None:
                return None
            token = uuid4().hex
            conn.execute(
                """UPDATE jobs SET state='running',attempts=attempts+1,
                lease_token=?,lease_until_ms=?,updated_at_ms=?,error_code=NULL WHERE id=?""",
                (token, now + lease_ms, now, row["id"]),
            )
            self._event(conn, row["id"], row["attempts"] + 1, "claimed", now)
            leased = conn.execute("SELECT * FROM jobs WHERE id=?", (row["id"],)).fetchone()
            return _view(leased) | {"lease_token": token}

    def _leased(self, conn, job_id, token, now):
        if not isinstance(job_id, str) or not isinstance(token, str):
            raise DomainError(409, "lease_lost")
        row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        if (
            row is None
            or row["state"] != "running"
            or row["lease_token"] != token
            or row["lease_until_ms"] <= now
        ):
            raise DomainError(409, "lease_lost")
        return row

    def heartbeat(self, job_id, token, lease_ms=10_000):
        _integer(lease_ms, 1000, 60_000, "invalid_lease_duration")
        with self._tx(write=True) as conn:
            now = self._now(conn)
            row = self._leased(conn, job_id, token, now)
            deadline = max(row["lease_until_ms"], now + lease_ms)
            conn.execute(
                "UPDATE jobs SET lease_until_ms=?,updated_at_ms=? WHERE id=?",
                (deadline, now, job_id),
            )
            return deadline

    def complete(self, job_id, token, result):
        with self._tx(write=True) as conn:
            now = self._now(conn)
            row = self._leased(conn, job_id, token, now)
            encoded = _result(result)
            conn.execute(
                """UPDATE jobs SET state='succeeded',result_json=?,lease_token=NULL,
                lease_until_ms=NULL,error_code=NULL,updated_at_ms=? WHERE id=?""",
                (encoded, now, job_id),
            )
            self._event(conn, job_id, row["attempts"], "succeeded", now)
            return _view(conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone())

    def _release(self, conn, row, now, code):
        dead = row["attempts"] >= row["max_attempts"]
        state = "dead" if dead else "queued"
        delay = 0 if dead else min(2000, 250 * 2 ** (row["attempts"] - 1))
        conn.execute(
            """UPDATE jobs SET state=?,available_at_ms=?,lease_token=NULL,
            lease_until_ms=NULL,error_code=?,updated_at_ms=? WHERE id=?""",
            (state, now + delay, code, now, row["id"]),
        )
        self._event(conn, row["id"], row["attempts"], "dead" if dead else "requeued", now, code)
        return state

    def fail(self, job_id, token):
        with self._tx(write=True) as conn:
            now = self._now(conn)
            row = self._leased(conn, job_id, token, now)
            self._release(conn, row, now, "handler_error")
            return _view(conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone())

    def recover(self, limit=100):
        _integer(limit, 1, 100, "invalid_limit")
        counts = {"requeued": 0, "dead": 0}
        with self._tx(write=True) as conn:
            now = self._now(conn)
            rows = conn.execute(
                """SELECT * FROM jobs WHERE state='running' AND lease_until_ms<=?
                ORDER BY lease_until_ms,id LIMIT ?""",
                (now, limit),
            ).fetchall()
            for row in rows:
                state = self._release(conn, row, now, "lease_expired")
                counts["dead" if state == "dead" else "requeued"] += 1
        return counts

    def cancel(self, job_id):
        _identifier(job_id)
        with self._tx(write=True) as conn:
            row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            if row is None:
                raise DomainError(404, "job_not_found")
            if row["state"] == "cancelled":
                return _view(row)
            if row["state"] in ("succeeded", "dead"):
                raise DomainError(409, "terminal_job")
            now = self._now(conn)
            conn.execute(
                """UPDATE jobs SET state='cancelled',lease_token=NULL,lease_until_ms=NULL,
                error_code=NULL,updated_at_ms=? WHERE id=?""",
                (now, job_id),
            )
            self._event(conn, job_id, row["attempts"], "cancelled", now)
            return _view(conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone())
