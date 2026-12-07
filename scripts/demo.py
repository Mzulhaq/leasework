"""Synthetic HTTP admission, real worker crash and stale-result rejection."""

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import closing, contextmanager
from http.client import HTTPConnection
from pathlib import Path
from threading import Thread

import uvicorn

from leasework.api import create_app
from leasework.store import Database, DomainError
from leasework.worker import run_once, summarize


def verify(condition, message):
    if not condition:
        raise RuntimeError(message)


@contextmanager
def server(db):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        instance = uvicorn.Server(
            uvicorn.Config(
                create_app(db),
                access_log=False,
                log_level="critical",
                http="h11",
                ws="none",
                timeout_graceful_shutdown=2,
            )
        )
        thread = Thread(target=instance.run, kwargs={"sockets": [listener]}, daemon=True)
        thread.start()
        try:
            until = time.monotonic() + 8
            while not instance.started:
                verify(thread.is_alive() and time.monotonic() < until, "Server startup failed")
                time.sleep(0.02)
            yield port
        finally:
            instance.should_exit = True
            thread.join(5)
            if thread.is_alive():
                instance.force_exit = True
                thread.join(2)
            verify(not thread.is_alive(), "Server shutdown failed")


def request(port, method, path, expected, payload=None, key=None):
    headers = {}
    body = None
    if payload is not None:
        body = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    if key is not None:
        headers["Idempotency-Key"] = key
    # Direct loopback connection ignores proxy settings and follows no redirects.
    with closing(HTTPConnection("127.0.0.1", port, timeout=5)) as conn:
        conn.request(method, path, body=body, headers=headers)
        with conn.getresponse() as response:
            verify(
                response.status == expected,
                f"Unexpected HTTP {response.status}; expected {expected}",
            )
            data = json.loads(response.read())
            verify("lease_token" not in json.dumps(data), "Public response exposed a lease token")
            return data


def wait_for(operation, predicate):
    until = time.monotonic() + 8
    while True:
        result = operation()
        if predicate(result):
            return result
        verify(time.monotonic() < until, "Recovery/retry deadline exceeded")
        time.sleep(0.02)


def assert_fenced(db, lease):
    try:
        db.complete(lease["id"], lease["lease_token"], summarize(lease["payload"]))
    except DomainError as exc:
        verify((exc.status, exc.code) == (409, "lease_lost"), "Unexpected stale-result error")
    else:
        raise RuntimeError("Obsolete worker result was accepted")


def exercise(db, port):
    payload = {"kind": "summary", "values": [4, -2, 8], "max_attempts": 3}

    def submit(key, attempts=3):
        return request(port, "POST", "/v1/jobs", 201, payload | {"max_attempts": attempts}, key)[
            "job"
        ]

    normal = submit("normal")
    for _ in range(5):
        replay = request(port, "POST", "/v1/jobs", 200, payload, "normal")
        verify(replay["job"]["id"] == normal["id"] and replay["replayed"], "Replay changed job")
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
    flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
    processes = []
    processed = 0
    try:
        for _ in range(2):
            processes.append(
                subprocess.Popen(
                    command,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    creationflags=flags,
                )
            )
        for process in processes:
            output, _ = process.communicate(timeout=20)
            verify(process.returncode == 0, "Worker process failed")
            processed += json.loads(output)["processed"]
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
            process.communicate(timeout=5)
    verify(processed == 1, "Duplicate worker claim")
    verify(db.get(normal["id"])["result"] == summarize(payload), "Wrong normal result")

    crashed = submit("crash")
    # A real child commits a lease, sends its capability over a private pipe and exits
    # abruptly before doing the work. Captured stdout is never forwarded or persisted.
    code = """import json,os,sys
from leasework.store import Database
lease=Database(sys.argv[1]).claim(1000)
print(json.dumps(lease),flush=True)
os._exit(7)
"""
    child = subprocess.run(
        [sys.executable, "-c", code, str(db.path)],
        capture_output=True,
        text=True,
        timeout=15,
        creationflags=flags,
    )
    verify(child.returncode == 7, "Crash simulation did not exit as expected")
    old = json.loads(child.stdout)
    verify(old["id"] == crashed["id"], "Crashed worker claimed unexpected job")
    recovery = wait_for(lambda: db.recover(1), lambda result: result["requeued"] == 1)
    current = wait_for(lambda: db.claim(10_000), lambda result: result is not None)
    verify(current["id"] == old["id"] and current["attempts"] == 2, "Recovery selected wrong job")
    assert_fenced(db, old)
    db.complete(current["id"], current["lease_token"], summarize(current["payload"]))

    retry = submit("retry", 2)

    def synthetic_failure(payload):
        raise RuntimeError("synthetic handler failure (not a production incident)")

    verify(
        run_once(db, handler=synthetic_failure)["outcome"] == "queued", "Failure was not retried"
    )
    verify(
        wait_for(lambda: run_once(db), lambda result: result["outcome"] != "idle")["outcome"]
        == "succeeded",
        "Retry did not succeed",
    )
    verify(db.get(retry["id"])["attempts"] == 2, "Wrong retry attempt count")
    dead = submit("dead", 2)
    verify(
        run_once(db, handler=synthetic_failure)["outcome"] == "queued", "First failure not queued"
    )
    verify(
        wait_for(
            lambda: run_once(db, handler=synthetic_failure),
            lambda result: result["outcome"] != "idle",
        )["outcome"]
        == "dead",
        "Retry limit failed",
    )
    verify(db.get(dead["id"])["attempts"] == 2, "Wrong dead attempt count")
    cancelled = submit("cancel")
    cancelled_lease = db.claim(10_000)
    verify(cancelled_lease["id"] == cancelled["id"], "Cancellation selected wrong job")
    request(port, "POST", f"/v1/jobs/{cancelled['id']}/cancel", 200, {})
    assert_fenced(db, cancelled_lease)

    for job in (normal, crashed, retry, dead, cancelled):
        request(port, "GET", f"/v1/jobs/{job['id']}", 200)
        request(port, "GET", f"/v1/jobs/{job['id']}/events", 200)
    metrics = request(port, "GET", "/v1/metrics", 200)
    expected = {"queued": 0, "running": 0, "succeeded": 3, "dead": 1, "cancelled": 1}
    verify(metrics == {"jobs": expected, "attempts": 8, "events": 21}, "Unexpected final metrics")
    return {
        "jobs": 5,
        "submission_replays": 5,
        "normal_worker_processes": 2,
        "normal_jobs_processed": processed,
        "crashed_worker_exit_code": child.returncode,
        "recovered_leases": recovery["requeued"],
        "stale_results_rejected": 2,
        "attempts": metrics["attempts"],
        "events": metrics["events"],
        "states": metrics["jobs"],
    }


def run_demo():
    with tempfile.TemporaryDirectory(prefix="leasework-demo-") as directory:
        db = Database(Path(directory) / "demo.db")
        db.initialize()
        with server(db) as port:
            return exercise(db, port)


if __name__ == "__main__":
    print(json.dumps(run_demo(), indent=2, sort_keys=True))
