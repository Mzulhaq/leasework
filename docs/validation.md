# Verification evidence

Checked December 7, 2026. These are reproducible correctness checks using synthetic data, not throughput benchmarks, production traffic or business outcomes.

## Local checks

Windows, Python 3.11.9, with the checked-in dependency locks:

```text
python -m pip install -r requirements.lock
python -m pip install --no-deps -e .
python -m pip check
python -m ruff check .
python -m ruff format --check .
python -m pytest --cov=leasework --cov-report=term-missing
python scripts/demo.py
python -m build
```

- Dependency check and Ruff checks passed; 62 tests passed.
- Parent-process package statement coverage: 89% (340 statements, 36 missed). Subprocess execution is tested but not merged into this coverage number; CLI parent-process coverage is 60%. Coverage excludes the demo and tests, and is not a reliability guarantee.
- Eight independent database connections competing for a job obtained exactly one lease. Two actual CLI processes processed one job with one attempt.
- An injected SQLite abort trigger rolled back submission, claim, completion, failure, recovery and cancellation together with their event writes. The HTTP database-error response was sanitized.
- A real child process exited with code 7 after committing its claim. Real-time recovery requeued it, and a new lease completed the job. Obsolete completion after recovery and after cancellation was rejected.
- The demo ended with five jobs, five submission replays, eight attempts, three successes, one dead job, one cancellation and 21 events. No clock injection is used in the demo.
- Review identified a partial worker-startup cleanup bug. A regression test reproduced the surviving child, then passed after cleanup encompassed process creation. It also verifies temporary database-directory removal on this failure path.
- Built wheel and source archive. Installed the wheel into a separate environment with only pinned runtime dependencies; verified package import from that environment, `pip check`, the installed CLI help, and the real crash demo.
- Started the installed wheel's CLI HTTP server and submitted the checked-in `examples/job.json`: creation returned 201, replay returned 200, and a separate CLI worker produced count 3, sum 10, minimum -2 and maximum 8. Server and temporary files were cleaned up.

To reproduce the clean runtime check after building (activate the new environment before the final commands):

```text
python -m venv .verify
# Linux/macOS: source .verify/bin/activate
# Windows PowerShell: .\.verify\Scripts\Activate.ps1
python -m pip install -r requirements-runtime.lock
python -m pip install --no-deps dist/leasework-0.1.0-py3-none-any.whl
python -m pip check
leasework --help
python scripts/demo.py
```

## Remote checks

The first three milestone CI runs passed on Linux Python 3.11/3.13 and Windows Python 3.11. The demo/packaging implementation commit [`8b03f0c`](https://github.com/Mzulhaq/leasework/commit/8b03f0c79af3d1768ec0b326d9346c4c4f098383) passed all four jobs in [CI run 47840456718](https://github.com/Mzulhaq/leasework/actions/runs/47840456718):

- Linux Python 3.11: dependencies, Ruff, tests, standalone demo and distribution build.
- Linux Python 3.13: the same checks.
- Windows Python 3.11: the same checks.
- Docker: image build and real HTTP/crash demo as nonroot with external networking disabled.

The final documentation commit runs the same complete workflow. Its exact commit/result is verified in the local portfolio ledger before completion; the [Actions page](https://github.com/Mzulhaq/leasework/actions/workflows/ci.yml) retains every milestone run.

Docker is unavailable on the local Windows host. These build/run commands passed in the GitHub Actions container job; no local container-success claim is made:

```text
docker build -t leasework .
docker run --rm --network none leasework
```

The Dockerfile uses nonroot UID 10001. The run disables external networking, while loopback remains available for the HTTP demo. Repository files are reviewed for credentials and private data before each push. No private career documents or local ledger/helper scripts are published.

Design, code, tests, documentation and review received substantial AI assistance. Review here means an implementation self-review, not an independent human review.
