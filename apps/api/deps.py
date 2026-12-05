"""Shared request state accessors, redaction, and health projection helpers."""
from __future__ import annotations

import asyncio
import functools
from datetime import datetime, timezone

from fastapi import FastAPI, Request

from apps.api.schemas import Input
from backend.persistence import Store, StoreError
from backend.services.credentials import redact


def _public(value):
    if isinstance(value, dict):
        return {
            k: _public(v)
            for k, v in value.items()
            if k.lower() not in {"api_key", "secret", "credential_ref", "authorization", "capability", "gateway_capability", "gateway_token", "csrf_token"}
        }
    if isinstance(value, list):
        return [_public(x) for x in value]
    if isinstance(value, str):
        return redact(value)
    return value


def _worker_health(record):
    result = {**(record or {}), "available": False}
    if not record or record.get("status") != "running":
        return {**result, "code": "worker_unavailable"}
    try:
        heartbeat = datetime.fromisoformat(record["heartbeat_at"].replace("Z", "+00:00"))
        age = (datetime.now(timezone.utc) - heartbeat).total_seconds()
    except (KeyError, ValueError, TypeError, AttributeError):
        return {**result, "code": "worker_heartbeat_invalid"}
    result["heartbeat_age_seconds"] = round(age, 3)
    result["available"] = -5 <= age <= 30
    if not result["available"]:
        result["code"] = "worker_heartbeat_stale" if age > 30 else "worker_heartbeat_invalid"
    return result


def app_store(app: FastAPI) -> Store:
    if app.state.store is None:
        app.state.store = Store(app.state.data_dir)
    return app.state.store


def get_store(request: Request) -> Store:
    return app_store(request.app)


async def run_control(app: FastAPI, method: str, *args, **kwargs):
    return await asyncio.get_running_loop().run_in_executor(
        app.state.control_executor,
        functools.partial(getattr(app.state.control, method), *args, **kwargs),
    )


def require_request_id(
    request: Request,
    payload: Input | None = None,
    *,
    query_id: str | None = None,
    message: str = "写操作需要 client_request_id 或 Idempotency-Key",
) -> str:
    value = (payload.client_request_id if payload is not None else query_id) or request.headers.get("idempotency-key")
    if not value or not str(value).strip():
        raise StoreError("request_id_required", message, 422)
    return value
