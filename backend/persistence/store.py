"""Transactional business persistence; no runtime or model work occurs here."""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

from backend.persistence.arbitration_store import ArbitrationStoreMixin
from backend.persistence.completion import ProjectCompletionStoreMixin
from backend.persistence.discussion_store import DiscussionStoreMixin
from backend.persistence.event_views import ACTIVITY_FILTER, message_search_text, project_tool_calls
from backend.persistence.primitives import (
    DEFAULT_TEAM,
    TERMINAL,
    StoreError,
    _DispatchDeferred,
    build_topology,
    canonical,
    new_id,
    now,
    utcnow,
)
from backend.persistence.repositories import (
    ArtifactsMemoryRepositoryMixin,
    ConversationRepositoryMixin,
    HandoffRepositoryMixin,
    ProjectRepositoryMixin,
    TaskRepositoryMixin,
)
from backend.persistence.resilience import is_storage_busy
from backend.persistence.runtime_recovery import RuntimeRecoveryStoreMixin
from packages.prompts.roles import VERSION as PROMPT_VERSION

_writer_locks = {}
_writer_locks_guard = threading.Lock()


class Store(
    ProjectRepositoryMixin,
    ConversationRepositoryMixin,
    HandoffRepositoryMixin,
    TaskRepositoryMixin,
    ArtifactsMemoryRepositoryMixin,
    ArbitrationStoreMixin,
    RuntimeRecoveryStoreMixin,
    DiscussionStoreMixin,
    ProjectCompletionStoreMixin,
):
    """SQLite-backed transactional store composed from domain repository mixins."""

    def __init__(self, data_dir: str | Path = "data"):
        self.data_dir = Path(data_dir).resolve()
        self.data_dir.mkdir(parents=True, exist_ok=True)
        (self.data_dir / "artifacts").mkdir(exist_ok=True)
        self.path = self.data_dir / "business.sqlite"
        with _writer_locks_guard:
            self._write_lock = _writer_locks.setdefault(os.path.normcase(str(self.path)), threading.RLock())
        with self.connect() as c:
            c.executescript(
                """
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS research_projects (
                id TEXT PRIMARY KEY, client_request_id TEXT UNIQUE NOT NULL,
                status TEXT NOT NULL, version INTEGER NOT NULL, data TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS documents (
                kind TEXT NOT NULL, id TEXT NOT NULL, research_id TEXT,
                version INTEGER NOT NULL DEFAULT 1, data TEXT NOT NULL,
                PRIMARY KEY(kind,id), FOREIGN KEY(research_id) REFERENCES research_projects(id));
            CREATE INDEX IF NOT EXISTS idx_docs_project ON documents(kind,research_id);
            CREATE INDEX IF NOT EXISTS idx_docs_status ON documents(kind,json_extract(data,'$.status'),research_id);
            CREATE TABLE IF NOT EXISTS events (
                research_id TEXT NOT NULL, seq INTEGER NOT NULL, event_id TEXT UNIQUE NOT NULL,
                data TEXT NOT NULL, PRIMARY KEY(research_id,seq),
                FOREIGN KEY(research_id) REFERENCES research_projects(id));
            CREATE TABLE IF NOT EXISTS messages (
                cursor INTEGER PRIMARY KEY AUTOINCREMENT, message_id TEXT UNIQUE NOT NULL,
                research_id TEXT NOT NULL, conversation_id TEXT NOT NULL,
                source_system TEXT NOT NULL, source_event_id TEXT NOT NULL, data TEXT NOT NULL,
                UNIQUE(source_system,source_event_id), FOREIGN KEY(research_id) REFERENCES research_projects(id));
            CREATE INDEX IF NOT EXISTS idx_messages_conversation ON messages(conversation_id,cursor);
            CREATE INDEX IF NOT EXISTS idx_messages_project ON messages(research_id,cursor);
            CREATE INDEX IF NOT EXISTS idx_messages_edge ON messages(research_id,json_extract(data,'$.edge_id'),cursor);
            CREATE UNIQUE INDEX IF NOT EXISTS idx_message_stream_source ON messages(
                COALESCE(json_extract(data,'$.stream_source_system'),json_extract(data,'$.source_system')),
                json_extract(data,'$.stream_source_event_id')) WHERE json_extract(data,'$.streaming_message')=1;
            CREATE TABLE IF NOT EXISTS message_stream_chunks (
                message_id TEXT NOT NULL, content_version INTEGER NOT NULL, chunk_id TEXT NOT NULL,
                content_hash TEXT NOT NULL, event_seq INTEGER,
                PRIMARY KEY(message_id,content_version,chunk_id),
                FOREIGN KEY(message_id) REFERENCES messages(message_id));
            CREATE INDEX IF NOT EXISTS idx_events_message ON events(research_id,json_extract(data,'$.payload.message_id'),seq);
            CREATE TABLE IF NOT EXISTS business_operations (
                id TEXT PRIMARY KEY, research_id TEXT NOT NULL, kind TEXT NOT NULL,
                unique_key TEXT UNIQUE NOT NULL, content_hash TEXT NOT NULL,
                payload TEXT NOT NULL, status TEXT NOT NULL, receipt TEXT, result TEXT,
                FOREIGN KEY(research_id) REFERENCES research_projects(id));
            CREATE TABLE IF NOT EXISTS stop_sync (
                research_id TEXT NOT NULL, stop_id TEXT NOT NULL, PRIMARY KEY(research_id,stop_id));
            CREATE TABLE IF NOT EXISTS idempotency (
                scope TEXT NOT NULL, request_id TEXT NOT NULL, request_hash TEXT NOT NULL,
                result TEXT NOT NULL, PRIMARY KEY(scope,request_id));
            """
            )
            c.execute("CREATE INDEX IF NOT EXISTS idx_events_type ON events(research_id,json_extract(data,'$.type'),seq)")
            c.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_arbitration_request_key ON documents(json_extract(data,'$.request_key')) "
                "WHERE kind='arbitration_request' AND json_extract(data,'$.request_key') IS NOT NULL"
            )
            c.execute(
                "CREATE INDEX IF NOT EXISTS idx_arbitration_scope ON documents(research_id,json_extract(data,'$.scope_id'),json_extract(data,'$.status')) "
                "WHERE kind='arbitration_request'"
            )
            c.execute(f"CREATE INDEX IF NOT EXISTS idx_events_activity ON events(research_id,seq) WHERE {ACTIVITY_FILTER}")
        if not self.get("settings", "team"):
            self.put("settings", "team", {**DEFAULT_TEAM, "version": 1})
        if not self.get("provider", "deepseek-default"):
            self.put(
                "provider",
                "deepseek-default",
                {
                    "id": "deepseek-default",
                    "name": "DeepSeek",
                    "display_name": "DeepSeek V4.1 Flash",
                    "model": "deepseek-flash",
                    "base_url": "https://api.deepseek.com/anthropic",
                    "version": 1,
                    "configured": False,
                    "credential_version": 0,
                    "test_status": "untested",
                },
            )

    @contextmanager
    def connect(self, write: bool = False):
        # The gateway and orchestration threads share a bounded writer queue.
        # SQLite still arbitrates writers in the API/Runner/other processes.
        locked, c = False, None
        try:
            if write:
                locked = self._write_lock.acquire(timeout=3)
                if not locked:
                    raise StoreError("storage_busy", "研究记录正在写入，稍后自动重试", 503)
            c = sqlite3.connect(self.path, timeout=3, isolation_level=None)
            c.row_factory = sqlite3.Row
            c.execute("PRAGMA foreign_keys=ON")
            c.execute("PRAGMA busy_timeout=3000")
            if write:
                c.execute("BEGIN IMMEDIATE")
            yield c
            if write:
                c.commit()
        except Exception as error:
            if write and c is not None:
                c.rollback()
            if is_storage_busy(error) and not isinstance(error, StoreError):
                raise StoreError("storage_busy", "研究记录正在写入，稍后自动重试", 503) from error
            raise
        finally:
            if c is not None:
                c.close()
            if locked:
                self._write_lock.release()

    transaction = connect

    def _get(self, c, kind, object_id):
        row = c.execute("SELECT data FROM documents WHERE kind=? AND id=?", (kind, object_id)).fetchone()
        return json.loads(row[0]) if row else None

    def _put(self, c, kind, object_id, data, research_id=None):
        existing = self._get(c, kind, object_id)
        if existing and research_id and existing.get("research_id") not in {None, research_id}:
            raise StoreError("cross_project_reference", "记录不属于当前研究", 403)
        if existing and kind in {
            "submission",
            "spec",
            "experiment_spec",
            "memory_version",
            "verification",
            "report_snapshot",
            "arbitration_snapshot",
            "arbitration_decision",
            "arbitration_effect",
            "discussion_finalization_snapshot",
        }:
            ignore = {"id", "research_id"} if kind in {"spec", "experiment_spec"} else {"version", "id", "research_id"}
            original = {k: v for k, v in existing.items() if k not in ignore}
            supplied = {k: v for k, v in data.items() if k not in ignore}
            if original != supplied:
                raise StoreError("immutable_evidence", "已提交证据不可修改；请创建新版本")
            return existing
        value = dict(data)
        value.setdefault("id", object_id)
        if research_id:
            value.setdefault("research_id", research_id)
        value["version"] = max(int(value.get("version", 1)), int((existing or {}).get("version", 0)) + 1)
        c.execute(
            "INSERT INTO documents(kind,id,research_id,version,data) VALUES (?,?,?,?,?) "
            "ON CONFLICT(kind,id) DO UPDATE SET data=excluded.data,version=excluded.version",
            (kind, object_id, research_id or (existing or {}).get("research_id"), value["version"], canonical(value)),
        )
        return value

    def put(self, kind, object_id, data, research_id=None):
        with self.connect(True) as c:
            existed = self._get(c, kind, object_id)
            result = self._put(c, kind, object_id, data, research_id)
            if not existed and research_id and kind == "submission":
                self._emit(
                    c,
                    research_id,
                    "submission.created",
                    {"submission_id": object_id},
                    line_id=data.get("line_id"),
                    cycle_id=data.get("cycle_id"),
                )
            return result

    def get(self, kind, object_id):
        with self.connect() as c:
            return self._get(c, kind, object_id)

    def patch(self, kind, object_id, **changes):
        with self.connect(True) as c:
            obj = self._get(c, kind, object_id)
            if obj is None:
                raise StoreError("not_found", "记录不存在", 404)
            return self._put(c, kind, object_id, {**obj, **changes}, obj.get("research_id"))

    def list(self, kind, research_id=None, **filters):
        with self.connect() as c:
            query = "SELECT data FROM documents WHERE kind=?"
            params = [kind]
            if research_id is not None:
                query += " AND research_id=?"
                params.append(research_id)
            items = [json.loads(r[0]) for r in c.execute(query, params)]
        return [x for x in items if all(x.get(k) == v for k, v in filters.items())]

    def _emit(self, c, research_id, event_type, payload=None, **refs):
        seq = c.execute("SELECT COALESCE(MAX(seq),0)+1 FROM events WHERE research_id=?", (research_id,)).fetchone()[0]
        event = {
            "schema_version": 1,
            "event_id": new_id("evt"),
            "seq": seq,
            "type": event_type,
            "research_id": research_id,
            "occurred_at": now(),
            "payload": payload or {},
            **refs,
        }
        c.execute("INSERT INTO events VALUES(?,?,?,?)", (research_id, seq, event["event_id"], canonical(event)))
        return event

    def emit(self, research_id, type, payload=None, **refs):
        with self.connect(True) as c:
            return self._emit(c, research_id, type, payload, **refs)

    def events(self, research_id, after=0, limit=500, *, detail=True):
        with self.connect() as c:
            return [
                json.loads(r[0])
                for r in c.execute(
                    "SELECT data FROM events WHERE research_id=? AND seq>?"
                    + ("" if detail else f" AND {ACTIVITY_FILTER}")
                    + " ORDER BY seq LIMIT ?",
                    (research_id, after, max(1, min(limit, 2000))),
                )
            ]

    def assert_progress(self, project, generation=None):
        if project["status"] in TERMINAL:
            raise StoreError("research_stopped", "研究已停止，不能继续推进")
        if project.get("deadline_at") and utcnow() >= datetime.fromisoformat(project["deadline_at"].replace("Z", "+00:00")):
            raise StoreError("deadline_reached", "研究总运行时间已到期")
        if generation is not None and generation != project["control_generation"]:
            raise StoreError("stale_generation", "控制代次已失效")

    def idempotent(self, scope, request_id, payload, action):
        request_hash = hashlib.sha256(canonical(payload).encode()).hexdigest()
        with self.connect(True) as c:
            row = c.execute("SELECT * FROM idempotency WHERE scope=? AND request_id=?", (scope, request_id)).fetchone()
            if row:
                if row["request_hash"] != request_hash:
                    raise StoreError("idempotency_conflict", "相同请求 ID 的内容发生变化")
                return json.loads(row["result"])
            result = action(c)
            c.execute("INSERT INTO idempotency VALUES(?,?,?,?)", (scope, request_id, request_hash, canonical(result)))
            return result


__all__ = [
    "ACTIVITY_FILTER",
    "DEFAULT_TEAM",
    "PROMPT_VERSION",
    "Store",
    "StoreError",
    "TERMINAL",
    "_DispatchDeferred",
    "_writer_locks",
    "_writer_locks_guard",
    "build_topology",
    "canonical",
    "is_storage_busy",
    "message_search_text",
    "new_id",
    "now",
    "project_tool_calls",
    "utcnow",
]
