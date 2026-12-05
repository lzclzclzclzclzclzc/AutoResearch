"""Local same-origin HTTP API entrypoint and app assembly."""
from __future__ import annotations

import os
import secrets
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse
from pydantic import ValidationError

from apps.api.deps import _public, _worker_health
from apps.api.routers import artifacts, conversations, providers, research, system
from apps.api.schemas import (
    MAX_PROVIDER_TEST_RESPONSE_BYTES,
    Command,
    Export,
    Input,
    Provider,
    Research,
    Team,
    _ResponseTooLargeError,
    _internal_service_ports,
    _url_port,
)
from backend.persistence import StoreError


def _register_middleware_and_handlers(app: FastAPI, *, testing: bool) -> None:
    @app.middleware("http")
    async def local_session(request: Request, call_next):
        host = request.url.hostname
        if host not in {"localhost", "127.0.0.1", "::1"} and not (testing and host == "testserver"):
            return JSONResponse({"code": "invalid_host", "message": "仅允许本机访问"}, status_code=403)
        origin = request.headers.get("origin")
        if origin and origin != f"{request.url.scheme}://{request.url.netloc}":
            return JSONResponse({"code": "invalid_origin", "message": "请求来源不匹配"}, status_code=403)
        if request.headers.get("sec-fetch-site") == "cross-site":
            return JSONResponse({"code": "cross_site_request", "message": "拒绝跨站请求"}, status_code=403)
        if request.url.path.startswith("/api/") and request.url.path not in {"/api/session", "/api/health"}:
            cookie = request.cookies.get("autoresearch_session", "")
            if not secrets.compare_digest(cookie, app.state.session_id):
                return JSONResponse({"code": "local_session_required", "message": "请刷新页面建立本机会话"}, status_code=401)
            if request.method not in {"GET", "HEAD", "OPTIONS"} and not secrets.compare_digest(
                request.headers.get("x-csrf-token", ""), app.state.csrf_token
            ):
                return JSONResponse({"code": "csrf_rejected", "message": "会话校验失败，请刷新页面"}, status_code=403)
        response = await call_next(request)
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "same-origin"
        response.headers["Cache-Control"] = "no-store" if request.url.path.startswith("/api/") else "no-cache"
        return response

    @app.exception_handler(StoreError)
    async def business_error(request, exc):
        return JSONResponse({"code": exc.code, "message": exc.message}, status_code=exc.status)

    @app.exception_handler(RequestValidationError)
    async def validation_error(request, exc):
        # Pydantic errors contain input values; never echo a rejected API key.
        fields = [{"field": ".".join(str(x) for x in e["loc"]), "message": e["msg"]} for e in exc.errors()]
        return JSONResponse({"code": "validation_error", "message": "输入参数无效", "fields": fields}, status_code=422)

    @app.exception_handler(ValidationError)
    async def nested_validation_error(request, exc):
        fields = [{"field": ".".join(str(x) for x in e["loc"]), "message": e["msg"]} for e in exc.errors()]
        return JSONResponse({"code": "validation_error", "message": "团队配置无效", "fields": fields}, status_code=422)

    @app.exception_handler(sqlite3.Error)
    async def db_error(request, exc):
        return JSONResponse(
            {"code": "storage_unavailable", "message": "业务存储暂不可用；立即终止与独立控制状态仍可使用"},
            status_code=503,
        )

    @app.exception_handler(OSError)
    async def filesystem_error(request, exc):
        return JSONResponse(
            {"code": "filesystem_unavailable", "message": "本机文件存储不可用，请检查空间与目录权限；停止通道仍独立工作"},
            status_code=503,
        )

    @app.exception_handler(Exception)
    async def internal_error(request, exc):
        return JSONResponse({"code": "service_unavailable", "message": "服务暂不可用，请检查本机服务状态后重试"}, status_code=503)


def create_app(data_dir: str | Path | None = None, control_client=None, *, testing: bool = False):
    root = Path(data_dir or os.environ.get("AUTORESEARCH_DATA_DIR", "data")).resolve()
    app = FastAPI(title="AutoResearch Local API", version="0.1.0")
    app.state.data_dir = root
    app.state.store = None
    app.state.session_id = secrets.token_urlsafe(32)
    app.state.csrf_token = secrets.token_urlsafe(32)
    app.state.stop_commands = {}
    # Control requests never join the business SQLite executor or wait for its locks.
    app.state.control_executor = ThreadPoolExecutor(max_workers=4, thread_name_prefix="independent-control")
    if control_client is None:
        from backend.runtime.control import ControlClient

        control_client = ControlClient()
    app.state.control = control_client

    _register_middleware_and_handlers(app, testing=testing)

    for router in (system.router, providers.router, research.router, conversations.router, artifacts.router):
        app.include_router(router)

    # Production serves the built UI from this origin. Vite proxies /api in development.
    web_root = Path(__file__).resolve().parents[1] / "web" / "dist"

    @app.get("/{file_path:path}", include_in_schema=False)
    def spa(file_path: str):
        if file_path.startswith("api/"):
            raise StoreError("endpoint_not_found", "接口不存在", 404)
        candidate = (web_root / file_path).resolve()
        if candidate.is_relative_to(web_root) and candidate.is_file():
            return FileResponse(candidate)
        index = web_root / "index.html"
        if index.is_file():
            return FileResponse(index)
        return JSONResponse({"message": "网页尚未构建，请先运行前端构建。API 已就绪。"}, status_code=503)

    return app


app = create_app()

__all__ = [
    "Command",
    "Export",
    "Input",
    "MAX_PROVIDER_TEST_RESPONSE_BYTES",
    "Provider",
    "Research",
    "Team",
    "_ResponseTooLargeError",
    "_internal_service_ports",
    "_public",
    "_url_port",
    "_worker_health",
    "app",
    "create_app",
]
