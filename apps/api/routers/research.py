"""Research lifecycle, snapshots, commands, control status, submissions, and memory routes."""
from __future__ import annotations

import asyncio
import hashlib
from pathlib import Path

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from apps.api.arbitration_views import request_list
from apps.api.deps import _public, app_store, get_store, require_request_id, run_control
from apps.api.schemas import Command, Input, Research, Team
from backend.adapters.provider_endpoints import messages_url
from backend.persistence import StoreError, canonical, now
from backend.persistence.store import DEFAULT_TEAM
from backend.services.credentials import CredentialService

router = APIRouter()


@router.post("/api/research", status_code=201)
def create_research(body: Research, request: Request):
    s = get_store(request)
    values = body.model_dump(exclude_none=True)
    values["client_request_id"] = require_request_id(request, body)
    request_payload = dict(values)
    values["_client_payload_hash"] = hashlib.sha256(canonical(values).encode()).hexdigest()
    # Validate nested team with the same strict field rules as the settings page.
    merged = {**DEFAULT_TEAM, **(s.get("settings", "team") or {}), **(body.team or {})}
    for field in ("model_concurrency", "experiment_concurrency"):
        if getattr(body, field) is not None:
            merged[field] = getattr(body, field)
    merged.pop("id", None)
    merged.pop("version", None)
    values["team"] = Team.model_validate(merged).model_dump(exclude={"client_request_id", "version"})
    if body.workspace_path:
        path = Path(body.workspace_path).expanduser().resolve()
        if not path.is_dir():
            raise StoreError("workspace_not_found", "指定的本机工作区目录不存在", 422)
        values["workspace_path"] = str(path)
    p = s.create_project(values, request_payload=request_payload)
    return {**_public(p), "topology": s.get("topology", p["id"])}


@router.get("/api/research")
def research_list(request: Request, include_deleted: bool = False):
    return {"items": _public(get_store(request).projects(include_deleted=include_deleted))}


@router.get("/api/research/{research_id}/configuration")
def research_configuration(research_id: str, request: Request):
    project = get_store(request).project(research_id)
    if project.get("deleted_at"):
        raise StoreError("research_deleted", "请先从已删除记录中恢复该任务", 404)
    team = project["config_snapshot"]["team"]
    return _public({
        "research_id": research_id,
        "title": project["title"],
        "topic": project["topic"],
        "description": project.get("description", ""),
        "workspace_path": project.get("workspace_path"),
        "mode": project["mode"],
        "team": {key: team[key] for key in DEFAULT_TEAM if key in team},
        "max_runtime_seconds": project["max_runtime_seconds"],
        "model_concurrency": team["model_concurrency"],
        "experiment_concurrency": team["experiment_concurrency"],
        "provider_config_id": project["provider_config_id"],
    })


@router.delete("/api/research/{research_id}")
def delete_research(research_id: str, request: Request, client_request_id: str | None = None):
    key = require_request_id(request, query_id=client_request_id, message="删除记录需要幂等请求 ID")
    return get_store(request).set_project_deleted(research_id, True, key)


@router.post("/api/research/{research_id}/restore")
def restore_research(research_id: str, body: Input, request: Request):
    return get_store(request).set_project_deleted(research_id, False, require_request_id(request, body))


@router.get("/api/research/{research_id}/snapshot")
def snapshot(research_id: str, request: Request):
    s = get_store(request)
    result = s.snapshot(research_id)
    result["arbitrations"] = request_list(s, research_id, result["snapshot_seq"])
    topology = result.setdefault("topology", {})
    nodes = topology.setdefault("nodes", [])
    if not any(node["id"] == "god" for node in nodes):
        nodes.append({"id": "god", "type": "role", "data": {"role": "god", "label": "God", "status": "idle"}})
    if not any(node["id"] == "watchdog" for node in nodes):
        nodes.append({"id": "watchdog", "type": "agent", "data": {"role": "watchdog", "label": "Watch Dog", "status": "idle"}})
    result["watchdog_events"] = s.list("watchdog_event", research_id)
    result["watchdog_actions"] = s.list("watchdog_action", research_id)
    return _public(result)


@router.get("/api/research/{research_id}/submissions/{submission_id}")
def submission(research_id: str, submission_id: str, request: Request):
    s = get_store(request)
    item = s.get("submission", submission_id)
    if not item or item.get("research_id") != research_id:
        raise StoreError("submission_not_found", "该研究中找不到提交包", 404)
    spec = s.get("spec", item.get("spec_id", "")) or s.get("experiment_spec", item.get("spec_id", ""))
    return _public({**item, "spec": spec, "verifications": s.list("verification", research_id, submission_version_id=submission_id)})


@router.get("/api/research/{research_id}/memory")
def memory(research_id: str, request: Request):
    s = get_store(request)
    p = s.project(research_id)
    return _public({"version": p.get("memory_version", 0), "items": s.list("memory_node", research_id), "history": s.list("memory_version", research_id)})


@router.post("/api/research/{research_id}/commands", status_code=202)
def command(research_id: str, body: Command, request: Request):
    app = request.app
    root = app.state.data_dir
    s = get_store(request)
    rid = require_request_id(request, body)
    payload = {"research_id": research_id, **body.model_dump(exclude={"client_request_id"})}

    def work():
        p = s.project(research_id)
        s.assert_progress(p)
        if p.get("started_at") and not app.state.control.allows_progress(research_id, p["control_generation"]):
            supervisor = s.get("task", f"{research_id}:supervisor")
            if (
                body.kind in {"retry", "recover"}
                and supervisor
                and supervisor.get("status") in {"pending", "running", "failed", "blocked"}
            ):
                # Only unfinished initial supervision can repair a missing
                # registration. Control retains all stop/restart tombstones.
                control_status = app.state.control.status(research_id)
                if control_status.get("state") == "unknown" and not control_status.get("stop_id"):
                    app.state.control.register_project(research_id, p["deadline_at"], p["control_generation"])
            if not app.state.control.allows_progress(research_id, p["control_generation"]):
                raise StoreError("control_denied", "独立控制服务不允许继续推进", 409)
        return p

    def commit(c, p):
        current = s._project(c, research_id)
        s.assert_progress(current, p["control_generation"])
        if body.kind == "pause":
            s._update_project(c, research_id, status="pausing")
        elif body.kind in {"resume", "retry", "recover"}:
            if body.kind == "resume" and current["status"] not in {"paused", "pausing"}:
                raise StoreError("not_paused", "当前研究未暂停")
            s._update_project(c, research_id, status="running" if current["started_at"] else "created", blocked_reason=None)
            s._retry_failed_tasks(c, research_id)
            s._emit(c, research_id, "research.resumed", {"deadline_at": current.get("deadline_at")})
        elif body.kind == "rebind_credential":
            # Rebinding rotates credentials for the frozen provider. Changing its
            # identity, endpoint or model requires a new research project. Keep
            # validation and the binding receipt in one transaction so a concurrent
            # settings save cannot change the target between checking and binding.
            provider_id = body.provider_config_id or current["provider_config_id"]
            provider = s._get(c, "provider", provider_id)
            if not provider:
                raise StoreError("credential_missing", "目标模型凭据不可用", 422)
            frozen = current["config_snapshot"]["provider"]
            if (
                provider_id != frozen.get("id", current["provider_config_id"])
                or provider.get("model", provider.get("model_id", "deepseek-flash"))
                != frozen.get("model", frozen.get("model_id", "deepseek-flash"))
                or messages_url(provider.get("base_url")) != messages_url(frozen.get("base_url"))
            ):
                raise StoreError(
                    "provider_binding_mismatch",
                    "只能为原提供方、模型和服务地址重绑凭据；请恢复原模型配置，或使用新配置创建研究",
                    409,
                )
            if not CredentialService(root, s).get_secret(provider_id, version=provider["credential_version"]):
                raise StoreError("credential_missing", "目标模型凭据不可用", 422)
            binding = {"provider_config_id": provider_id, "credential_version": provider["credential_version"]}
            s._update_project(c, research_id, **binding)
            s._emit(c, research_id, "credential.rebound", binding)
            return {
                "command_id": rid,
                "id": rid,
                "research_id": research_id,
                "kind": body.kind,
                "status": "applied",
                "created_at": now(),
                "version": 1,
                **binding,
            }
        return {
            "command_id": rid,
            "id": rid,
            "research_id": research_id,
            "kind": body.kind,
            "status": "applied",
            "created_at": now(),
            "version": 1,
        }

    return s.idempotent_io(
        "command",
        rid,
        payload,
        work,
        commit,
        legacy_kind="command",
        legacy_match=lambda doc: doc.get("research_id") == research_id and doc.get("kind") == body.kind,
        conflict_message="请求 ID 已用于其他研究命令",
    )


@router.post("/api/research/{research_id}/terminate", status_code=202)
async def terminate(research_id: str, body: Input, request: Request):
    rid = require_request_id(request, body)
    app = request.app
    # Deliberately no Store construction, project read or business dependency here.
    try:
        result = await run_control(app, "terminate", research_id, reason="user_requested", stop_id=rid)
    except Exception:
        return JSONResponse(
            {
                "code": "control_unavailable",
                "message": "独立停止通道不可达，停止尚未确认",
                "confirmed": False,
                "command_id": rid,
                "stop_journal_persisted": False,
                "db_synced": False,
            },
            status_code=503,
        )
    app.state.stop_commands[rid] = research_id
    return {"command_id": rid, "db_synced": False, **result}


@router.get("/api/research/{research_id}/control-status")
async def control_status(research_id: str, request: Request):
    try:
        return _public(await run_control(request.app, "status", research_id))
    except Exception:
        return JSONResponse(
            {"code": "control_unavailable", "message": "独立控制状态不可达，执行停止状态未确认", "confirmed": False},
            status_code=503,
        )


@router.get("/api/commands/{command_id}")
async def command_status(command_id: str, request: Request):
    app = request.app
    if command_id in app.state.stop_commands:
        return _public({"command_id": command_id, **(await run_control(app, "status", app.state.stop_commands[command_id]))})
    s = await asyncio.to_thread(app_store, app)
    item = await asyncio.to_thread(s.get_idempotent_result, "command", command_id, legacy_kind="command")
    if not item:
        raise StoreError("command_not_found", "命令不存在；停止命令请查询项目独立控制状态", 404)
    return _public(item)
