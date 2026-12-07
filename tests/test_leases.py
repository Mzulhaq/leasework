from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from leasework.store import Database, DomainError

RESULT = {"count": 3, "sum": 6, "min": 1, "max": 3}


def queued(db, key="one", attempts=3):
    return db.submit(key, {"kind": "summary", "values": [1, 2, 3], "max_attempts": attempts})[0]


def assert_lost(call):
    with pytest.raises(DomainError) as exc:
        call()
    assert (exc.value.status, exc.value.code) == (409, "lease_lost")


def test_claim_complete_and_public_redaction(db):
    job = queued(db)
    lease = db.claim(1000)
    assert lease["id"] == job["id"] and lease["attempts"] == 1
    assert db.claim(1000) is None
    assert "lease_token" not in db.get(job["id"])
    done = db.complete(job["id"], lease["lease_token"], RESULT)
    assert done["state"] == "succeeded" and done["result"] == RESULT
    assert_lost(lambda: db.complete(job["id"], lease["lease_token"], RESULT))
    assert [e["event"] for e in db.events(job["id"])] == ["submitted", "claimed", "succeeded"]
    assert db.submit("one", job["payload"]) == (done, True)


def test_expiry_recovery_and_stale_token_fencing(db):
    clock = [1000]
    db.clock = lambda: clock[0]
    job = queued(db)
    old = db.claim(1000)
    clock[0] = 2000
    assert_lost(lambda: db.complete(job["id"], old["lease_token"], RESULT))
    assert_lost(lambda: db.heartbeat(job["id"], old["lease_token"], 1000))
    assert db.recover(100) == {"requeued": 1, "dead": 0}
    assert db.claim(1000) is None
    clock[0] = 2250
    new = db.claim(1000)
    assert new["attempts"] == 2 and new["lease_token"] != old["lease_token"]
    assert_lost(lambda: db.fail(job["id"], old["lease_token"]))
    assert db.complete(job["id"], new["lease_token"], RESULT)["state"] == "succeeded"


def test_heartbeat_and_deadline_boundary(db):
    clock = [1000]
    db.clock = lambda: clock[0]
    job = queued(db)
    lease = db.claim(1000)
    clock[0] = 1900
    assert db.heartbeat(job["id"], lease["lease_token"], 1000) == 2900
    clock[0] = 2000
    assert db.recover(100) == {"requeued": 0, "dead": 0}
    clock[0] = 2900
    assert_lost(lambda: db.fail(job["id"], lease["lease_token"]))


def test_retry_backoff_and_dead_limit(db):
    clock = [1000]
    db.clock = lambda: clock[0]
    job = queued(db, attempts=3)
    for attempt, delay in [(1, 250), (2, 500), (3, 0)]:
        lease = db.claim(1000)
        assert lease["attempts"] == attempt
        state = db.fail(job["id"], lease["lease_token"])
        assert state["state"] == ("dead" if attempt == 3 else "queued")
        assert state["available_at_ms"] == clock[0] + delay
        if delay:
            clock[0] += delay - 1
            assert db.claim(1000) is None
            clock[0] += 1
    assert db.claim(1000) is None
    assert db.get(job["id"])["error_code"] == "handler_error"


def test_expired_last_attempt_goes_dead_and_recovery_is_bounded(db):
    clock = [1000]
    db.clock = lambda: clock[0]
    for i in range(3):
        queued(db, str(i), 1)
        db.claim(1000)
    clock[0] = 2000
    assert db.recover(2) == {"requeued": 0, "dead": 2}
    assert db.recover(2) == {"requeued": 0, "dead": 1}
    assert db.recover(2) == {"requeued": 0, "dead": 0}


@pytest.mark.parametrize("running", [False, True])
def test_cancel_fences_queued_or_running(db, running):
    job = queued(db)
    lease = db.claim(1000) if running else None
    cancelled = db.cancel(job["id"])
    assert cancelled["state"] == "cancelled"
    assert db.cancel(job["id"]) == cancelled
    assert db.claim(1000) is None
    if lease:
        assert_lost(lambda: db.complete(job["id"], lease["lease_token"], RESULT))


def test_terminal_cancellation_is_conflict(db):
    job = queued(db)
    lease = db.claim(1000)
    db.complete(job["id"], lease["lease_token"], RESULT)
    with pytest.raises(DomainError) as error:
        db.cancel(job["id"])
    assert error.value.status == 409


@pytest.mark.parametrize("value", [True, 0, 999, 60001, "1000"])
def test_invalid_lease_duration(db, value):
    with pytest.raises(DomainError):
        db.claim(value)


@pytest.mark.parametrize("value", [True, 0, 101, "1"])
def test_invalid_recovery_limit(db, value):
    with pytest.raises(DomainError):
        db.recover(value)


def test_bad_result_and_wrong_token_leave_running(db):
    job = queued(db)
    lease = db.claim(1000)
    assert_lost(lambda: db.complete(job["id"], "wrong", RESULT))
    with pytest.raises(DomainError):
        db.complete(job["id"], lease["lease_token"], {"secret": "no"})
    assert db.get(job["id"])["state"] == "running"


def test_eight_independent_claimants_get_one_lease(db):
    job = queued(db)
    barrier = Barrier(8, timeout=10)

    def claim(_):
        peer = Database(db.path)
        barrier.wait()
        return peer.claim(60000)

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(claim, range(8)))
    leases = [r for r in results if r]
    assert len(leases) == 1 and leases[0]["id"] == job["id"]
    assert db.get(job["id"])["attempts"] == 1
