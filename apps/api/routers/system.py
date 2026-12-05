"""Session, health, team settings, and local machine resource endpoints."""
from __future__ import annotations

import asyncio

from fastapi import APIRouter, Request, Response

from apps.api.deps import _public, _worker_health, app_store, get_store, require_request_id, run_control
from apps.api.schemas import Team
from backend.persistence import StoreError
from backend.persistence.store import build_topology

router = APIRouter()


@router.get("/api/session")
async def session(request: Request, response: Response):
    response.set_cookie(
        "autoresearch_session",
        request.app.state.session_id,
        httponly=True,
        samesite="strict",
        max_age=86400,
        path="/",
    )
    return {"csrf_token": request.app.state.csrf_token, "local_only": True}


@router.get("/api/health")
async def health(request: Request):
    app = request.app
    try:
        ctrl = await run_control(app, "status")
        control_health = {"available": True, **{k: v for k, v in ctrl.items() if k != "projects"}}
        if isinstance(ctrl.get("projects"), dict):
            control_health["project_count"] = len(ctrl["projects"])
    except Exception:
        control_health = {"available": False, "code": "control_unavailable", "message": "独立控制通道不可达，启动门禁关闭"}
    try:
        s = await asyncio.to_thread(app_store, app)
        worker = await asyncio.to_thread(s.get, "system", "worker")
        database = "available"
    except Exception:
        worker, database = None, "unavailable"
    from backend.adapters.dsh import runtime_availability

    runtime = await asyncio.to_thread(runtime_availability)
    worker_raw = _worker_health(worker)
    worker_health = {k: v for k, v in worker_raw.items() if k not in {"pid", "owner", "dsh"}}
    raw_runtime = (worker or {}).get("dsh", runtime)
    runtime_health = {k: v for k, v in raw_runtime.items() if k != "dsh_bin"} if isinstance(raw_runtime, dict) else raw_runtime
    healthy = (
        database == "available"
        and control_health["available"]
        and not control_health.get("journal_unknown")
        and worker_health["available"]
    )
    return _public({
        "status": "ok" if healthy else "degraded",
        "database": database,
        "control": control_health,
        "worker": worker_health,
        "runtime": runtime_health,
        "version": "0.1.0",
    })


@router.get("/api/settings/team")
def get_team(request: Request):
    team = get_store(request).get("settings", "team")
    return _public({k: v for k, v in team.items() if k != "id"})


@router.put("/api/settings/team")
def save_team(body: Team, request: Request):
    s = get_store(request)
    rid = require_request_id(request, body)
    payload = body.model_dump(exclude={"client_request_id"})
    values = body.model_dump(exclude={"client_request_id", "version"})

    def save(c):
        old = s._get(c, "settings", "team")
        if body.version is None or old["version"] != body.version:
            raise StoreError("version_conflict", "配置已变化，请重新读取后保存")
        return s._put(c, "settings", "team", values)

    return s.idempotent("team", rid, payload, save)


@router.post("/api/settings/team/preview")
def preview_team(body: Team):
    return build_topology(body.model_dump())


@router.get("/api/resources")
async def resources():
    from backend.runtime.runner import RunnerClient, detect_resources

    try:
        result = await asyncio.to_thread(RunnerClient().resources)
        return _public({"available": True, **result})
    except Exception:
        return _public({
            "available": False,
            "capacity": await asyncio.to_thread(detect_resources),
            "allocations": [],
            "message": "Runner 不可达，资源授权与实验启动已关闭",
        })
