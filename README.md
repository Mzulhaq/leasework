# LeaseWork

**In progress — lease state-machine milestone.** A small background-job service exploring expiring worker leases and stale-worker fencing. Durable admission, claims, heartbeats, result publication, retries, recovery and cancellation are implemented in the local store API. A bounded worker CLI, HTTP observability/cancellation and executable crash demo are planned next. See [design](docs/design.md).

Python 3.11 or 3.13. From the repository root:

```bash
python -m venv .venv
# Linux/macOS: source .venv/bin/activate
# Windows PowerShell: .\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.lock
python -m pip install --no-deps -e .
python -m pip check
leasework serve
```

The server binds127.0.0.1:8000, using leasework.db. Set LEASEWORK_DATABASE or pass `--database PATH` before the subcommand. `.env.example` is a guide, not automatically loaded. There is no authentication: use loopback only. `GET /health` checks schema/connectivity. `POST /v1/jobs` accepts `{"kind":"summary","values":[3,1,2],"max_attempts":3}` with `Idempotency-Key: sample-1`; a new job returns201, replay200, changed payload409. `GET /v1/jobs/{id}` reads its public state. The same key stays associated with its job indefinitely.

```bash
python -m pytest -q
python -m ruff check .
python -m ruff format --check .
```

Tests use temporary databases. No external services or private data are required. Substantial AI assistance is used; review and understand the project before adapting it for your resume. Code and synthetic examples are MIT licensed.

## Lease semantics

Trusted workers call `Database.claim(lease_ms)` with a 1,000–60,000 ms duration. The claim transaction selects one due queued job, increments its attempt and returns a fresh lease token. `complete(id, token, result)`, `fail(id, token)` and `heartbeat(id, token, lease_ms)` require the current token and an unexpired running lease when checked under the write lock. Invalid ownership returns `409 lease_lost` without changing the job. Tokens never appear in public HTTP job views or event records. Heartbeats extend the deadline and never shorten an existing lease.

`recover(limit)` processes at most 1–100 expired jobs in a transaction. It clears the old token, requeues with backoff, or marks the job dead when its attempt budget is exhausted. `fail` uses the same retry policy. Delays are 250, 500, 1,000 and 2,000 ms before subsequent attempts; max_attempts is 1–5. Neither expired ownership nor a handler failure restores an attempt. `cancel(id)` fences queued/running jobs immediately; repeated cancellation is idempotent, and succeeded/dead jobs conflict.

The state change and its transition event commit together. Separate connections coordinate through SQLite `BEGIN IMMEDIATE`, not a process-local mutex. Fencing controls which result can be stored; it does not guarantee a handler executes once. External side effects would need their own idempotency or fencing support. This implementation accepts only a pure summary handler's bounded integer result shape; trusted workers remain responsible for computing it correctly.
