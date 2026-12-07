import json
import os
import sqlite3
import subprocess
import sys

import pytest
from fastapi.testclient import TestClient

from leasework.api import create_app
from leasework.cli import main
from leasework.worker import run_once, summarize


def seed(db):
    return db.submit("one", {"kind": "summary", "values": [-2, 5, 0]})[0]


def test_worker_success_and_idle(db):
    job = seed(db)
    assert run_once(db)["outcome"] == "succeeded"
    assert db.get(job["id"])["result"] == {"count": 3, "sum": 3, "min": -2, "max": 5}
    assert run_once(db) == {"outcome": "idle"}
    assert summarize(job["payload"]) == db.get(job["id"])["result"]


@pytest.mark.parametrize("invalid_result", [False, True])
def test_handler_errors_are_safe_and_retryable(db, invalid_result):
    job = seed(db)

    def handler(payload):
        if invalid_result:
            return {"private": "SYNTHETIC_PRIVATE_ERROR"}
        raise RuntimeError("SYNTHETIC_PRIVATE_ERROR")

    outcome = run_once(db, handler=handler)
    assert outcome["outcome"] == "queued"
    assert "PRIVATE" not in json.dumps(db.get(job["id"])) + json.dumps(db.events(job["id"]))


def test_worker_does_not_publish_after_cancellation(db):
    job = seed(db)

    def handler(payload):
        db.cancel(job["id"])
        return summarize(payload)

    assert run_once(db, handler=handler)["outcome"] == "lease_lost"
    assert db.get(job["id"])["result"] is None


def test_two_cli_processes_do_not_double_claim(db):
    job = seed(db)
    command = [
        sys.executable,
        "-m",
        "leasework.cli",
        "--database",
        str(db.path),
        "work",
        "--max-jobs",
        "1",
    ]
    processes = [
        subprocess.Popen(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
        )
        for _ in range(2)
    ]
    outputs = []
    try:
        for process in processes:
            out, err = process.communicate(timeout=20)
            assert process.returncode == 0, err
            outputs.append(json.loads(out))
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
    assert sum(x["processed"] for x in outputs) == 1
    assert db.get(job["id"])["state"] == "succeeded"
    assert db.get(job["id"])["attempts"] == 1


def test_cancel_events_metrics_http(db):
    job = seed(db)
    with TestClient(create_app(db)) as client:
        assert client.post(f"/v1/jobs/{job['id']}/cancel", json={}).json()["state"] == "cancelled"
        events = client.get(f"/v1/jobs/{job['id']}/events").json()
        assert [e["event"] for e in events] == ["submitted", "cancelled"]
        metrics = client.get("/v1/metrics").json()
        assert metrics == {
            "jobs": {"queued": 0, "running": 0, "succeeded": 0, "dead": 0, "cancelled": 1},
            "attempts": 0,
            "events": 2,
        }


@pytest.mark.parametrize("action", ["submit", "claim", "complete", "fail", "recover", "cancel"])
def test_transition_event_failure_rolls_back_entire_operation(db, action):
    clock = [1000]
    db.clock = lambda: clock[0]
    job = seed(db)
    lease = db.claim(1000) if action in {"complete", "fail", "recover"} else None
    if action == "recover":
        clock[0] = 2000
    before = db.get(job["id"])
    before_events = db.events(job["id"])
    with sqlite3.connect(db.path) as conn:
        conn.execute("""CREATE TRIGGER reject_event BEFORE INSERT ON events BEGIN
            SELECT RAISE(ABORT,'SYNTHETIC_PRIVATE_ERROR'); END""")
    with pytest.raises(sqlite3.IntegrityError):
        if action == "submit":
            db.submit("second", job["payload"])
        elif action == "claim":
            db.claim(1000)
        elif action == "complete":
            db.complete(job["id"], lease["lease_token"], summarize(job["payload"]))
        elif action == "fail":
            db.fail(job["id"], lease["lease_token"])
        elif action == "recover":
            db.recover(100)
        else:
            db.cancel(job["id"])
    assert db.get(job["id"]) == before and db.events(job["id"]) == before_events
    with sqlite3.connect(db.path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0] == 1
    with TestClient(create_app(db)) as client:
        response = client.post(
            "/v1/jobs", json=job["payload"], headers={"Idempotency-Key": "second"}
        )
        assert response.status_code == 503 and response.json() == {"error": "database_unavailable"}


@pytest.mark.parametrize(
    "args",
    [
        ["serve", "--port", "65536"],
        ["work", "--max-jobs", "0"],
        ["work", "--lease-seconds", "61"],
        ["recover", "--limit", "101"],
        ["serve", "--database", "SYNTHETIC_PRIVATE_PATH"],
    ],
)
def test_cli_bad_arguments_redacted_before_open(tmp_path, capsys, args):
    path = tmp_path / "not-created.db"
    with pytest.raises(SystemExit) as exc:
        main(["--database", str(path), *args])
    assert exc.value.code == 2 and not path.exists()
    assert json.loads(capsys.readouterr().err) == {"error": "invalid_command_arguments"}
