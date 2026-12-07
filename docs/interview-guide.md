# Walkthrough and practice

Start with `python scripts/demo.py`. The API validates synthetic summary jobs and stores their normalized payload under an idempotency key. A separate worker process claims a due job in a short SQLite transaction, obtaining a new lease token. It releases the database lock before computing and can publish only while it still owns an unexpired lease. State changes and event rows commit together.

The demo's crashed child exits after claiming. Recovery clears that attempt's token and schedules a retry. A fresh claim gets another token; the old worker's completion is rejected. Finish by inspecting counts for succeeded, dead and cancelled jobs. These are actual local scenarios, not production usage or throughput measurements.

## Questions with answer notes

1. **Why are a lease and a token both necessary?** A deadline permits recovery when a worker disappears. The new token distinguishes the next owner from a stale worker that resumes later. A token alone would leave lost work owned forever; a deadline alone would not distinguish generations of owners.
2. **Why isn't this exactly-once execution?** A worker may perform its computation or external effect and crash before acknowledging. Recovery can execute it again. LeaseWork only fences publication to its own database. The fixed handler is pure; a payment or email handler would need additional receiver-side guarantees.
3. **How can separate processes claim safely?** BEGIN IMMEDIATE acquires SQLite's write lock before checking a due job and changing its state. Claim selection, attempt increment and event insertion are one transaction. This serializes writers; it is not a distributed lock across machines.
4. **What happens at the lease boundary?** Deadline <= database time means lost ownership. Complete, fail and heartbeat check it while holding the write lock. Recovery may happen later, but an expired worker already cannot publish. Wall-clock changes remain a limitation.
5. **Why does a crashed attempt count against the limit?** A crash may occur after partial execution. Counting claims bounds total attempts instead of allowing an endlessly crashing job to bypass the retry limit. The dead state preserves the payload and safe failure classification for inspection.
6. **How does retry admission differ from job submission idempotency?** The submission key avoids creating duplicate logical jobs. Each execution attempt still needs its own ownership token. A replay after completion returns the same terminal job; a new submission key intentionally represents a new job.
7. **What if writing the event fails?** The enclosing transaction rolls back the associated job mutation too. Tests install a real SQLite abort trigger and compare state before and after submission, claim, completion, failure, recovery and cancellation.
8. **What does cancellation guarantee?** It prevents the worker from publishing a result afterward. It does not forcibly stop the process or reverse an external side effect. The handler must cooperate if it needs to stop computation early.

## Small exercise

Add a validated job priority from 0–3. Include it in the canonical idempotency payload and select the highest priority due job first, preserving deterministic creation-time/ID order within a priority. Test that a not-yet-due retry cannot skip its delay, same-key priority changes conflict, and concurrent workers still obtain a single lease. Explain how strict priority could starve lower-priority work. Do not claim fairness without implementing and testing it.

## Resume drafts

Adapt these only after reviewing the substantially AI-assisted implementation and doing work you can explain:

- Implemented a Python/FastAPI job service with durable admission, expiring worker leases, fenced result publication, bounded retries and cancellation.
- Tested concurrent claims and transaction rollback, and built a real-process crash-recovery demo that rejects results from obsolete workers.

Architecture, code, tests, documentation and review received substantial AI assistance. Describe your actual contribution accurately; there is no unaided-authorship, production-deployment or business-impact claim.
