# LeaseWork

**In progress — durable submission foundation.** A small background-job service exploring expiring worker leases and stale-worker fencing. This first milestone stores validated summary jobs with idempotent submission and status reads. Worker leases, retry/recovery, cancellation and the executable crash demo are planned next. See [design](docs/design.md).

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
