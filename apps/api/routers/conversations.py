"""Conversations, messages, SSE event streams, tool calls, executions, and arbitrations."""
from __future__ import annotations

import asyncio
import sqlite3

from fastapi import APIRouter, Query, Request
from fastapi.responses import StreamingResponse

from apps.api.arbitration_views import request_detail, request_list
from apps.api.deps import _public, app_store, get_store
from backend.persistence import StoreError, canonical

router = APIRouter()


@router.get("/api/research/{research_id}/arbitrations")
def arbitrations(
    research_id: str,
    request: Request,
    scope_kind: str | None = None,
    scope_id: str | None = None,
    status: str | None = None,
    after: str | None = Query(default=None, max_length=300),
    limit: int = Query(default=50, ge=1, le=200),
    at_seq: int | None = Query(default=None, ge=0),
):
    s = get_store(request)
    s.project(research_id)
    rows = sorted(request_list(s, research_id, at_seq), key=lambda row: row["arbitration_id"])
    rows = [
        row
        for row in rows
        if (not scope_kind or row.get("scope_kind") == scope_kind)
        and (not scope_id or row.get("scope_id") == scope_id)
        and (not status or row["status"] == status)
        and (not after or row["arbitration_id"] > after)
    ]
    return _public({"items": rows[:limit], "next_cursor": rows[limit - 1]["arbitration_id"] if len(rows) > limit else None})


@router.get("/api/research/{research_id}/arbitrations/{arbitration_id}")
def arbitration_detail(research_id: str, arbitration_id: str, request: Request, at_seq: int | None = Query(default=None, ge=0)):
    s = get_store(request)
    s.project(research_id)
    req = s.get("arbitration_request", arbitration_id)
    if not req or req.get("research_id") != research_id:
        raise StoreError("arbitration_not_found", "该研究中找不到仲裁请求", 404)
    detail = request_detail(s, research_id, req, at_seq)
    if detail is None:
        raise StoreError("arbitration_not_found", "当前回放位置尚无该仲裁请求", 404)
    return _public(detail)


@router.get("/api/research/{research_id}/timeline")
def timeline(research_id: str, request: Request, after: int = 0, limit: int = 200, detail: bool = False):
    s = get_store(request)
    s.project(research_id)
    events = s.events(research_id, after, limit, detail=detail)
    return _public({"items": events, "next_cursor": events[-1]["seq"] if events else after})


@router.get("/api/research/{research_id}/tool-calls")
def tool_calls(
    research_id: str,
    request: Request,
    conversation_id: str | None = None,
    before: int | None = Query(default=None, ge=1),
    limit: int = 50,
    q: str | None = Query(default=None, max_length=1000),
    at_seq: int | None = Query(default=None, ge=0),
):
    s = get_store(request)
    s.project(research_id)
    if conversation_id:
        conversation = s.get("conversation", conversation_id)
        if not conversation or conversation["research_id"] != research_id:
            raise StoreError("conversation_not_found", "会话不属于当前研究", 404)
    return _public(s.tool_calls(research_id, conversation_id, before, limit, q, at_seq))


@router.get("/api/research/{research_id}/events")
async def stream_events(research_id: str, request: Request, after: int = 0):
    s = await asyncio.to_thread(app_store, request.app)
    await asyncio.to_thread(s.project, research_id)
    try:
        cursor = max(after, int(request.headers.get("last-event-id", "0")))
    except ValueError:
        raise StoreError("invalid_cursor", "事件游标无效", 422)

    async def stream():
        nonlocal cursor
        idle = 0
        while not await request.is_disconnected():
            try:
                batch = await asyncio.to_thread(s.events, research_id, cursor, 200)
            except StoreError as exc:
                if exc.code == "storage_busy":
                    await asyncio.sleep(0.5)
                    continue
                raise
            except sqlite3.Error:
                yield 'event: storage.unavailable\ndata: {"code":"storage_unavailable"}\n\n'
                return
            if batch:
                for event in batch:
                    cursor = event["seq"]
                    yield f"id: {cursor}\nevent: {event['type']}\ndata: {canonical(_public(event))}\n\n"
                idle = 0
            else:
                idle += 1
                if idle % 30 == 0:
                    yield ": keepalive\n\n"
                await asyncio.sleep(0.25)

    return StreamingResponse(stream(), media_type="text/event-stream", headers={"X-Accel-Buffering": "no", "Cache-Control": "no-store"})


@router.get("/api/research/{research_id}/conversations")
def conversations(
    research_id: str,
    request: Request,
    agent_id: str | None = None,
    group_id: str | None = None,
    kind: str | None = None,
    line_id: str | None = None,
    at_seq: int | None = Query(default=None, ge=0),
):
    from backend.persistence.conversation_views import conversation_list

    rows = conversation_list(
        get_store(request),
        research_id,
        identity=agent_id or group_id,
        kind=kind,
        line_id=line_id,
        at_seq=at_seq,
    )
    return _public({"items": rows})


@router.get("/api/conversations/{conversation_id:path}/messages")
def conversation_messages(
    conversation_id: str,
    request: Request,
    before: int | None = None,
    limit: int = 50,
    q: str | None = Query(default=None, max_length=1000),
    at_seq: int | None = Query(default=None, ge=0),
):
    s = get_store(request)
    if not s.get("conversation", conversation_id):
        raise StoreError("conversation_not_found", "会话不存在", 404)
    return _public(s.messages(conversation_id, before, limit, q=q, at_seq=at_seq))


@router.get("/api/research/{research_id}/messages/{message_id}")
def referenced_message(research_id: str, message_id: str, request: Request, at_seq: int | None = Query(default=None, ge=0)):
    s = get_store(request)
    s.project(research_id)
    with s.connect() as c:
        row = c.execute(
            "SELECT cursor, conversation_id FROM messages WHERE research_id=? AND message_id=?",
            (research_id, message_id),
        ).fetchone()
    if row:
        page = s.messages(row["conversation_id"], before=row["cursor"] + 1, limit=1, at_seq=at_seq)
        if page["items"] and page["items"][0]["message_id"] == message_id:
            return _public(page["items"][0])
    raise StoreError("message_not_found", "当前记录中找不到引用消息", 404)


@router.get("/api/research/{research_id}/agents/{agent_id:path}/executions")
def agent_executions(research_id: str, agent_id: str, request: Request):
    s = get_store(request)
    s.project(research_id)
    executions = s.list("execution", research_id) + s.list("agent_execution", research_id)
    return _public({"items": [x for x in executions if x.get("agent_id") == agent_id or x.get("agent_id", "").startswith(agent_id + "/")]})


@router.get("/api/research/{research_id}/edges/{edge_id:path}/messages")
def edge_messages(
    research_id: str,
    edge_id: str,
    request: Request,
    before: int | None = None,
    limit: int = 100,
    q: str | None = Query(default=None, max_length=1000),
    at_seq: int | None = Query(default=None, ge=0),
):
    s = get_store(request)
    s.project(research_id)
    return _public(s.edge_messages(research_id, edge_id, before, min(max(limit, 1), 200), q=q, at_seq=at_seq))
