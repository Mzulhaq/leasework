"""One bounded worker attempt; handlers never run inside the claim transaction."""

from leasework.store import DomainError


def summarize(payload):
    values = payload["values"]
    return {"count": len(values), "sum": sum(values), "min": min(values), "max": max(values)}


def _failed(db, lease):
    try:
        job = db.fail(lease["id"], lease["lease_token"])
        return {"outcome": job["state"], "job_id": job["id"]}
    except DomainError as error:
        if error.code != "lease_lost":
            raise
        return {"outcome": "lease_lost", "job_id": lease["id"]}


def run_once(db, lease_ms=10_000, handler=summarize):
    db.recover(100)
    lease = db.claim(lease_ms)
    if lease is None:
        return {"outcome": "idle"}
    try:
        result = handler(lease["payload"])
    except Exception:
        # Store only a fixed classification; raw handler exceptions can contain secrets.
        return _failed(db, lease)
    try:
        job = db.complete(lease["id"], lease["lease_token"], result)
    except DomainError as error:
        if error.code == "invalid_result":
            return _failed(db, lease)
        if error.code != "lease_lost":
            raise
        return {"outcome": "lease_lost", "job_id": lease["id"]}
    return {"outcome": job["state"], "job_id": job["id"]}
