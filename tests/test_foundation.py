import sqlite3

import pytest
from fastapi.testclient import TestClient

from leasework.api import create_app
from leasework.store import Database, DomainError


def test_submission_replay_conflict_and_restart(db):
    job, replay = db.submit("sample-1", {"kind": "summary", "values": [3, 1, 2]})
    assert not replay and job["state"] == "queued" and job["attempts"] == 0
    assert db.submit("sample-1", {"values": [3, 1, 2], "kind": "summary", "max_attempts": 3}) == (
        job,
        True,
    )
    with pytest.raises(DomainError) as error:
        db.submit("sample-1", {"kind": "summary", "values": [4]})
    assert error.value.code == "idempotency_conflict"
    assert Database(db.path).get(job["id"]) == job
    assert "lease_token" not in job and "key" not in job


@pytest.mark.parametrize(
    "payload",
    [
        {},
        [],
        {"kind": "run", "values": [1]},
        {"kind": "summary", "values": []},
        {"kind": "summary", "values": [True]},
        {"kind": "summary", "values": [1.0]},
        {"kind": "summary", "values": [1000001]},
        {"kind": "summary", "values": [1] * 1001},
        {"kind": "summary", "values": [1], "max_attempts": True},
        {"kind": "summary", "values": [1], "max_attempts": 6},
        {"kind": "summary", "values": [1], "path": "file"},
    ],
)
def test_bad_payload(db, payload):
    with pytest.raises(DomainError) as error:
        db.submit("key", payload)
    assert error.value.status == 422


@pytest.mark.parametrize("key", ["", "a b", "a" * 65, "é", None])
def test_bad_key(db, key):
    with pytest.raises(DomainError) as error:
        db.submit(key, {"kind": "summary", "values": [1]})
    assert error.value.status == 422


def test_unknown_schema_fails_closed(db):
    with sqlite3.connect(db.path) as conn:
        conn.execute("PRAGMA user_version=99")
    with pytest.raises(DomainError):
        db.initialize()
    with pytest.raises(DomainError):
        db.health()


def test_http_submission(db):
    with TestClient(create_app(db)) as client:
        assert client.get("/health").json() == {"status": "ok", "schema_version": 1}
        payload = {"kind": "summary", "values": [1, 2, 3]}
        response = client.post("/v1/jobs", json=payload, headers={"Idempotency-Key": "one"})
        assert response.status_code == 201
        job = response.json()["job"]
        assert client.get(f"/v1/jobs/{job['id']}").json() == job
        assert (
            client.post("/v1/jobs", json=payload, headers={"Idempotency-Key": "one"}).status_code
            == 200
        )
        assert client.get("/v1/jobs/not-a-uuid").status_code == 404
        assert response.headers["cache-control"] == "no-store"


@pytest.mark.parametrize(
    "body", [b'{"kind":"summary","values":[1],"values":[2]}', b'{"values":NaN}', b"\xff", b"{"]
)
def test_invalid_json(db, body):
    with TestClient(create_app(db)) as client:
        response = client.post(
            "/v1/jobs",
            content=body,
            headers={"Idempotency-Key": "one", "Content-Type": "application/json"},
        )
        assert response.status_code == 400


def test_streamed_limit_and_duplicate_header(db):
    with TestClient(create_app(db)) as client:
        assert (
            client.post(
                "/v1/jobs",
                content=iter([b" " * 8192, b" " * 8193]),
                headers={"Content-Type": "application/json", "Idempotency-Key": "one"},
            ).status_code
            == 413
        )
        assert client.post("/v1/jobs", content="x").status_code == 415
        assert (
            client.post(
                "/v1/jobs",
                json={"kind": "summary", "values": [1]},
                headers=[("Idempotency-Key", "one"), ("Idempotency-Key", "two")],
            ).status_code
            == 422
        )
