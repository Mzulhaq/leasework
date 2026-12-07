# LeaseWork

**Verified December 7, 2026:** 62 tests, Linux/Windows CI and the nonroot Docker demo passed. LeaseWork is a small background-job service demonstrating expiring worker leases and stale-worker fencing. An old worker cannot publish after recovery or cancellation changes ownership. It is a local teaching project with synthetic inputs, not a production queue. See [design](docs/design.md) and [verification evidence](docs/validation.md).

## Setup and real crash demo

Python 3.11 or 3.13. From the repository root:

```bash
python -m venv .venv
# Linux/macOS: source .venv/bin/activate
# Windows PowerShell: .\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.lock
python -m pip install --no-deps -e .
python -m pip check
python scripts/demo.py
```

The demo starts a real loopback HTTP server and worker subprocesses against a temporary SQLite database. One child commits a claim and exits abruptly with code 7; the demo waits for actual lease expiry, recovers the job and rejects that child's obsolete result. Explicit synthetic handler failures exercise retry and dead paths. It also cancels running work and verifies that its result is rejected. All processes, sockets and temporary files are cleaned up. No external network access is needed after installation.

Observed outcomes: five jobs, five submission replays, eight total attempts, three successes, one dead job, one cancellation, two stale-result rejections and 21 transition events. These are fixed correctness scenarios, not throughput or production-impact measurements. The demo uses real database time, not an injected clock. Lease tokens travel over a captured private child-process pipe for the fencing check; they are not printed or persisted outside the temporary database.

To explore a persistent local queue, run `leasework serve` in one terminal. The server binds `127.0.0.1:8000`, using `leasework.db`. Set `LEASEWORK_DATABASE` or pass `--database PATH` before the subcommand. `.env.example` is a guide, not automatically loaded. There is no authentication: use loopback only. In another terminal:

```bash
# Windows PowerShell: use curl.exe instead of curl.
curl -H "Content-Type: application/json" -H "Idempotency-Key: example-1" --data-binary @examples/job.json http://127.0.0.1:8000/v1/jobs
leasework work --max-jobs 10 --lease-seconds 10
```

`GET /health` checks schema/connectivity. `POST /v1/jobs` accepts `{"kind":"summary","values":[3,1,2],"max_attempts":3}` with an Idempotency-Key; a new job returns 201, replay 200, changed payload 409. `GET /v1/jobs/{id}` reads its public state and result. The same key stays associated with its job indefinitely. A new key represents a new logical job. Route metadata appears at `/docs`, but the manually streamed parser does not generate Swagger request-body forms.

```bash
python -m pytest -q
python -m ruff check .
python -m ruff format --check .
python -m build
```

Tests use temporary databases. On PowerShell with restricted activation, invoke `.\.venv\Scripts\python.exe` and `.\.venv\Scripts\leasework.exe` directly. On Linux/macOS their paths are `.venv/bin/python` and `.venv/bin/leasework`. No external services or private data are required.

## Lease semantics

Trusted workers call `Database.claim(lease_ms)` with a 1,000–60,000 ms duration. The claim transaction selects one due queued job, increments its attempt and returns a fresh lease token. `complete(id, token, result)`, `fail(id, token)` and `heartbeat(id, token, lease_ms)` require the current token and an unexpired running lease when checked under the write lock. Invalid ownership returns `409 lease_lost` without changing the job. Tokens never appear in public HTTP job views or event records. Heartbeats extend the deadline and never shorten an existing lease.

`recover(limit)` processes at most 1–100 expired jobs in a transaction. It clears the old token, requeues with backoff, or marks the job dead when its attempt budget is exhausted. `fail` uses the same retry policy. Delays are 250, 500, 1,000 and 2,000 ms before subsequent attempts; max_attempts is 1–5. Neither expired ownership nor a handler failure restores an attempt. `cancel(id)` fences queued/running jobs immediately; repeated cancellation is idempotent, and succeeded/dead jobs conflict.

The state change and its transition event commit together. Separate connections coordinate through SQLite `BEGIN IMMEDIATE`, not a process-local mutex. Fencing controls which result can be stored; it does not guarantee a handler executes once. External side effects would need their own idempotency or fencing support. This implementation accepts only a pure summary handler's bounded integer result shape; trusted workers remain responsible for computing it correctly.

## Run a worker and inspect progress

In another terminal using the same database path:

```bash
leasework work --max-jobs 10 --lease-seconds 10
leasework recover --limit 100
```

The worker recovers a bounded set of expired leases before claiming each job, runs the summary handler outside the transaction, and publishes under its lease. `work` stops on idle or after 1–100 attempts (default 10). A delayed retry may not yet be due, so rerun the worker later; there is no automatic daemon or scheduler. No background heartbeat is started: custom long-running trusted handlers must manage renewal explicitly. Fixed summary jobs compute count, sum, minimum and maximum of bounded integer lists. A handler exception or invalid result becomes a safe `handler_error` classification; exception text is not persisted or printed. Database failures propagate to a generic CLI error instead of silently retrying an uncertain write.

`POST /v1/jobs/{id}/cancel` with JSON `{}` cancels queued/running work. `GET /v1/jobs/{id}/events` returns transition metadata without tokens. `GET /v1/metrics` returns one snapshot of state counts, total attempts and event count. Heartbeats update the lease but do not create unbounded event history. The APIs are local and unauthenticated; any local client with access can read or cancel a job.

## Architecture and tradeoffs

```mermaid
flowchart LR
    A[Validated HTTP submission] --> Q[(Durable queued job)]
    Q --> C[Short transaction: claim and new token]
    C --> W[Handler runs outside transaction]
    W --> F[Check current token and deadline]
    F --> R[Commit result plus event]
    C --> X[Crash or expired lease]
    X --> B[Recovery: backoff or dead state]
    B --> Q
    K[Cancellation] --> F
```

- SQLite keeps setup small and coordinates processes on one host. `BEGIN IMMEDIATE` serializes writers; a 5-second busy timeout bounds lock waiting. This is not a multi-host database or a PostgreSQL implementation. The default rollback journal is retained. See [SQLite transaction documentation](https://www.sqlite.org/lang_transaction.html).
- Explicit read transactions give metrics a consistent snapshot. Every job transition and event insert is atomic. Tests use a SQLite abort trigger to prove rollback rather than only mocking an API call.
- Millisecond database wall time drives leases and backoff. Clock jumps can extend or shorten effective ownership. There is no distributed-clock guarantee or monotonic time persisted across processes.
- Idempotency keys and all jobs/events are retained without pruning. Queue growth increases storage and query cost; no fairness, starvation or throughput guarantee is claimed. Oldest due queued jobs are selected by creation time and ID.
- Result fencing protects this database. A lost response after a successful commit can leave a worker uncertain; inspect the persisted job instead of assuming execution did not happen. Cancellation cannot undo external effects or forcibly interrupt a handler.

## Packaging and limits

```bash
docker build -t leasework .
docker run --rm --network none leasework
```

Docker is optional locally. The image runs the demo as nonroot UID 10001, with external networking disabled in CI. Runtime dependencies are pinned separately from development dependencies. The wheel contains the library and CLI; the source archive includes scripts, tests, examples and docs. [Validation evidence](docs/validation.md) records actual environments and outcomes.

Accepted input is deliberately small: only `kind=summary`, 1–1,000 integer values in ±1,000,000, and max_attempts 1–5. Booleans, extra fields, duplicate keys, nonfinite JSON and invalid UTF-8 are rejected; streamed HTTP bodies are capped at 16 KiB. A request cannot choose code, URLs or file paths. The result shape is bounded integer statistics. This is not an arbitrary-code execution service.

There is no authentication, rate limiter, TLS endpoint, deployment, scheduler, auto-renewing long-job worker, manual dead-job reset, or PostgreSQL backend. Use a local disk, one host, and a trusted operator. Schema versions fail closed; initialize a new database once before starting workers, with no migration or simultaneous-initialization guarantee. The bounded worker must be rerun by the operator or an external supervisor. The provided CLI disables access logs and uses generic diagnostics; external infrastructure may log differently.

The [interview guide](docs/interview-guide.md) provides a walkthrough, answer notes, resume drafts and a priority exercise. [Career fit](docs/career-fit.md) records current employer skill references and their limits. Substantial AI assistance contributed to design, implementation, tests, documentation and review. Describe your own contributions after reviewing and understanding the work. No unaided authorship, employment experience, production traffic or business impact is claimed. Code and synthetic examples are MIT licensed.
