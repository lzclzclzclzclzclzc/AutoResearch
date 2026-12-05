"""HTTP client and FastAPI server application for the Runner supervisor."""
from __future__ import annotations

import argparse
import hmac
import os
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import quote

from .control import ControlClient, ControlUnavailable
from .control import _request as _default_request
from .runner_resources import ResourceConflict

if TYPE_CHECKING:
    from .runner import RunnerSupervisor

_request = _default_request


def _call_request(*args, **kwargs):
    if _request is not _default_request:
        return _request(*args, **kwargs)
    runner_mod = sys.modules.get("backend.runtime.runner")
    if runner_mod is not None:
        runner_fn = getattr(runner_mod, "_request", None)
        if runner_fn is not None:
            return runner_fn(*args, **kwargs)
    return _request(*args, **kwargs)


class RunnerClient:
    def __init__(self, base_url: str | None = None, token: str | None = None):
        self.base_url = (base_url or os.environ.get("AUTORESEARCH_RUNNER_URL", "http://127.0.0.1:8767")).rstrip("/")
        self.token = token

    def resources(self) -> dict:
        return _call_request(f"{self.base_url}/resources", token=self.token)

    def request_allocation(self, payload: dict) -> dict:
        return _call_request(f"{self.base_url}/allocations", payload, self.token, timeout=8)

    def run_light_cpu(self, payload: dict) -> dict:
        # The operation itself obeys the project deadline. HTTP timeout only detaches observation.
        return _call_request(f"{self.base_url}/light-cpu", payload, self.token, timeout=3600)

    def light_cpu_operation(self, payload: dict) -> dict:
        return _call_request(f"{self.base_url}/light-cpu-operation", payload, self.token, timeout=8)

    def cancel_light_execution(self, parent_execution_id: str) -> dict:
        return _call_request(f"{self.base_url}/cancel-light-execution", {"parent_execution_id": parent_execution_id}, self.token)

    def start(self, payload: dict) -> dict:
        return _call_request(f"{self.base_url}/start", payload, self.token, timeout=30)

    submit = start

    def status(self, run_id: str | None = None) -> dict:
        suffix = f"/{quote(run_id, safe='')}" if run_id else ""
        return _call_request(f"{self.base_url}/status{suffix}", token=self.token)

    def collect(self, run_id: str, offset: int = 0, limit: int = 65536) -> dict:
        return _call_request(f"{self.base_url}/collect", {"run_id": run_id, "offset": offset, "limit": limit}, self.token)

    def request_stop(self, run_id: str, reason: str = "early_stopped", operation_id: str | None = None) -> dict:
        return _call_request(f"{self.base_url}/request-stop", dict(run_id=run_id, reason=reason, operation_id=operation_id), self.token)

    def stop_receipt(self, operation_id: str) -> dict:
        return _call_request(f"{self.base_url}/stop-receipt", {"operation_id": operation_id}, self.token)

    def stop_project(self, research_id: str, reason: str = "user_requested") -> dict:
        return _call_request(f"{self.base_url}/stop-project", dict(research_id=research_id, reason=reason), self.token)


def create_app(
    data_dir: str | Path = "data",
    supervisor: RunnerSupervisor | None = None,
    control_url: str | None = None,
    self_url: str = "http://127.0.0.1:8767",
):
    from fastapi import FastAPI, Request
    from fastapi.responses import JSONResponse

    if supervisor is None:
        from .runner import RunnerSupervisor

        service = RunnerSupervisor(data_dir, ControlClient(control_url), self_url=self_url)
    else:
        service = supervisor

    @asynccontextmanager
    async def lifespan(app):
        yield
        service.close()

    app = FastAPI(title="AutoResearch experiment supervisor", lifespan=lifespan)
    app.state.supervisor = service

    @app.middleware("http")
    async def local_auth(request: Request, call_next):
        secret = os.environ.get("AUTORESEARCH_SESSION_TOKEN")
        if secret and not hmac.compare_digest(request.headers.get("x-autoresearch-token", ""), secret):
            return JSONResponse(status_code=403, content={"code": "runner_auth_required"})
        if request.headers.get("origin"):
            return JSONResponse(status_code=403, content={"code": "runner_internal_only"})
        return await call_next(request)

    @app.exception_handler(PermissionError)
    async def forbidden(request, exc):
        return JSONResponse(status_code=403, content={"code": "permission_denied", "retryable": False, "message": str(exc)})

    @app.exception_handler(ResourceConflict)
    async def conflict(request, exc):
        return JSONResponse(status_code=409, content={"code": "resource_conflict", "retryable": True, "message": str(exc)})

    @app.exception_handler(ValueError)
    async def invalid(request, exc):
        return JSONResponse(status_code=409, content={"code": "local_operation_rejected", "retryable": False, "message": str(exc)})

    @app.exception_handler(ControlUnavailable)
    async def control_error(request, exc):
        return JSONResponse(
            status_code=503 if exc.code == "control_unavailable" else 409,
            content={"code": exc.code, "message": str(exc)},
        )

    @app.get("/health")
    def health():
        return {"status": "ok", "runner_instance_id": service.instance_id, "runner_generation": service.generation}

    @app.get("/resources")
    def resources():
        return service.resources()

    @app.post("/allocations")
    def allocate(payload: dict):
        return service.request_allocation(payload)

    @app.post("/light-cpu")
    def light_cpu(payload: dict):
        return service.run_light_cpu(payload)

    @app.post("/light-cpu-operation")
    def light_cpu_operation(payload: dict):
        return service.light_cpu_operation(payload)

    @app.post("/cancel-light-execution")
    def cancel_light_execution(payload: dict):
        return service.light_cpu.cancel_parent(**payload)

    @app.post("/start")
    def start(payload: dict):
        return service.start(payload)

    @app.get("/status")
    def status_all():
        return service.status()

    @app.get("/status/{run_id}")
    def status_one(run_id: str):
        return service.status(run_id)

    @app.post("/collect")
    def collect(payload: dict):
        return service.collect(**payload)

    @app.post("/request-stop")
    def stop(payload: dict):
        return service.request_stop(**payload)

    @app.post("/stop-receipt")
    def stop_receipt(payload: dict):
        return service.stop_receipt(**payload)

    @app.post("/stop-project")
    def stop_project(payload: dict):
        return service.stop_project(**payload)

    return app


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", default=os.environ.get("AUTORESEARCH_DATA_DIR", "data"))
    parser.add_argument("--port", type=int, default=8767)
    parser.add_argument("--control-url", default=None)
    args = parser.parse_args()
    import uvicorn

    uvicorn.run(
        create_app(args.data_dir, control_url=args.control_url, self_url=f"http://127.0.0.1:{args.port}"),
        host="127.0.0.1",
        port=args.port,
        log_level="warning",
    )
