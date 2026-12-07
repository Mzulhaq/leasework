# LeaseWork design and milestone plan

Chosen December 7, 2026. Portfolio gap: separate worker processes, lease ownership, crash recovery and stale-worker fencing. Prior projects cover webhooks, ETL, retrieval, inference, inventory transactions and authorization. This is a compact local teaching service, not a production queue or AI model.

## Contract and decisions

Python 3.11/3.13, FastAPI, standard-library SQLite, pytest, Ruff and GitHub Actions. SQLite is file-backed on one host; writers serialize with BEGIN IMMEDIATE. Every connection enables foreign keys and a 5-second busy timeout. Database clock uses integer epoch milliseconds. Wall-clock jumps can affect lease timing; no monotonic distributed-clock claim. Unknown schema versions fail closed. Initialize with one operator; no migration framework.

Only a pure integer-summary job is accepted: kind=summary, values is 1–1000 integers from -1,000,000 to 1,000,000 (booleans rejected), max_attempts 1–5 default3. Result contains count,sum,min,max. HTTP bodies bounded16KiB; unknown/duplicate fields, nonfinite JSON, malformed UTF-8 and invalid values rejected. No request can supply Python code, file paths or URLs. Inputs and examples are synthetic.

Submission uses a unique Idempotency-Key (1–64 ASCII letters/digits/_/-), compared with canonical normalized payload. Same key/same payload returns the existing job, even if terminal; changed payload conflicts. Job ID UUID, public status/result, attempt count, due time, creation/update time. A transition table records job, attempt, event, safe error code and database time; it never contains a lease token or raw exception.

States queued -> running -> succeeded; failures/expiry -> queued with backoff or dead after max attempts. queued/running -> cancelled. Claim under a write transaction selects the oldest due queued job, increments attempt and generates a new random lease token. Lease1–60seconds. Token and deadline are returned only to trusted local workers, never public HTTP reads. Completion, failure and heartbeat require current token, running state and an unexpired deadline; otherwise409 lease_lost with no write. Heartbeat extends from current DB time, at most60seconds. Cancellation fences a worker immediately but cannot undo already executed external effects.

Recovery scans at most1–100 expired running jobs in one short transaction. A recovered attempt counts against max attempts. Retry delay is deterministic exponential backoff: 250ms * 2^(attempt-1), up to2seconds (five-attempt bound). A job may execute again on a later attempt after a crash; result publication accepts only a current lease. No exactly-once execution/delivery claim. Fixed pure handler has no external side effects. No heartbeat background thread: long-running custom handlers must renew their lease themselves. The bounded CLI worker stops when idle or after its job budget; an external supervisor must rerun it. Queue retention, scheduling infrastructure, priority, fairness, authentication and production deployment are outside scope.

HTTP submission/read/events/metrics/cancellation on loopback. Worker claim/ack/fail/heartbeat are Python/store operations via trusted local CLI, not remote endpoints. API database errors are generic503 and access logs disabled by supplied CLI. Metrics expose bounded state counts and total attempts, not credentials. All state changes and transition events commit atomically; injected event-write failure rolls back both.

## Real milestone sequence

1. Durable submission, idempotency, status/health HTTP and CLI; tests, minimal CI, public push.
2. Lease state machine: claims, fencing, heartbeat, retries, dead path, cancellation/recovery; state and concurrency tests; push.
3. Actual bounded worker, HTTP cancellation/events/metrics, subprocess and rollback tests; push.
4. Real HTTP/multiprocess crash-recovery demo, packaging, Windows/container CI, architecture/interview material; local verification and push.
5. Record successful remote evidence, verify final commit/CI, mark ledger complete.

Each milestone implements/tests its own scope before commit and push. Keep repository marked in progress until final verification. Actual push times/evidence live in the workspace portfolio ledger. No manufactured history, arbitrary delays, backdating or false authorship claims.

## Interfaces and checks

`Database(path, clock=None)`: test-only clock injection; initialize(), health(), submit(key,payload)->(job,replayed), get(id), claim(lease_ms), heartbeat(id,token,lease_ms), complete(id,token,result), fail(id,token), recover(limit), cancel(id), events(id), metrics(). Read views exclude token/internal canonical payload. `worker.run_once(db,lease_ms,handler=summarize)` handles one job and publishes only under its lease.

Tests cover restart persistence, normalized replay/conflict, expired/stale token operations, heartbeat boundaries, exact max attempts/backoff, concurrent independent connections, cancellation while running, dead state, and transaction rollback. Demo kills a process after claim, waits for real expiry, recovers, then rejects its obsolete token. Test and demo results are correctness scenarios, not throughput benchmarks. Review implementation and limitations before publication.

Substantial AI assistance is used for design, implementation, tests, documentation and review. Describe personal contribution honestly after understanding the code.
