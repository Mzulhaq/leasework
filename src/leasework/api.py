"""Bounded HTTP admission; worker capabilities never leave the local store API."""

import json
import sqlite3

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from starlette.concurrency import run_in_threadpool

from leasework.store import DomainError


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate key")
        result[key] = value
    return result


def _constant(value):
    raise ValueError("nonfinite value")


async def read_json(request):
    if request.headers.get("content-type", "").split(";", 1)[0].lower() != "application/json":
        raise DomainError(415, "json_required")
    data = bytearray()
    async for chunk in request.stream():
        if len(data) + len(chunk) > 16_384:
            raise DomainError(413, "body_too_large")
        data.extend(chunk)
    try:
        return json.loads(data.decode("utf-8"), object_pairs_hook=_pairs, parse_constant=_constant)
    except (ValueError, UnicodeError, RecursionError):
        raise DomainError(400, "invalid_json") from None


def create_app(db):
    app = FastAPI(title="LeaseWork", version="0.1.0")

    @app.middleware("http")
    async def no_store(request, call_next):
        response = await call_next(request)
        response.headers["Cache-Control"] = "no-store"
        return response

    @app.exception_handler(DomainError)
    async def domain_error(request, exc):
        return JSONResponse({"error": exc.code}, status_code=exc.status)

    @app.exception_handler(sqlite3.Error)
    async def database_error(request, exc):
        return JSONResponse({"error": "database_unavailable"}, status_code=503)

    @app.get("/health")
    def health():
        return db.health()

    @app.post("/v1/jobs")
    async def submit(request: Request):
        payload = await read_json(request)
        keys = request.headers.getlist("idempotency-key")
        if len(keys) != 1:
            raise DomainError(422, "invalid_idempotency_key")
        job, replay = await run_in_threadpool(db.submit, keys[0], payload)
        return JSONResponse({"job": job, "replayed": replay}, status_code=200 if replay else 201)

    @app.get("/v1/jobs/{job_id}")
    def get_job(job_id: str):
        return db.get(job_id)

    @app.get("/v1/jobs/{job_id}/events")
    def events(job_id: str):
        return db.events(job_id)

    @app.get("/v1/metrics")
    def metrics():
        return db.metrics()

    @app.post("/v1/jobs/{job_id}/cancel")
    async def cancel(job_id: str, request: Request):
        if await read_json(request) != {}:
            raise DomainError(422, "empty_object_required")
        return await run_in_threadpool(db.cancel, job_id)

    return app
