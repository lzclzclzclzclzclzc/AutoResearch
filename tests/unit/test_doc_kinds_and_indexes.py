"""Unit tests for unified DocKind registry, hot-entity indexes, and idempotent migrations."""
from __future__ import annotations

import ast
import json
import pathlib
import re
import sqlite3
from enum import StrEnum

import pytest

from backend.persistence import Store, StoreError
from backend.persistence.kinds import (
    ACTIVE_RUN_KINDS,
    CANONICAL_KINDS,
    COMPLETION_DOC_KINDS,
    EXECUTION_KINDS,
    EXPORT_ALL_KINDS,
    HOT_DOC_KINDS,
    IMMUTABLE_KINDS,
    LEGACY_KIND_ALIASES,
    LIVENESS_DOC_KINDS,
    RECOVERY_CANCEL_KINDS,
    RECOVERY_OUTBOX_KINDS,
    SPEC_KINDS,
    DocKind,
    is_known_kind,
    normalize_kind,
)


REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]


class _ConfirmingControl:
    def __init__(self):
        self.seq = 0
        self.receipts = {}

    def confirm_operation(self, research_id, operation_id, content_hash, control_generation=1):
        if operation_id in self.receipts:
            return self.receipts[operation_id]
        self.seq += 1
        receipt = {
            "research_id": research_id,
            "operation_id": operation_id,
            "content_hash": content_hash,
            "control_epoch": "test-epoch",
            "control_seq": self.seq,
            "control_generation": control_generation,
            "persisted": True,
        }
        self.receipts[operation_id] = receipt
        return receipt

    def allows_progress(self, research_id, control_generation=None):
        return True

    def get_confirmation(self, operation_id):
        return self.receipts.get(operation_id)


def _plan_details(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> list[str]:
    return [row[3] for row in conn.execute(f"EXPLAIN QUERY PLAN {sql}", params).fetchall()]


def test_dockind_strenum_aliases_and_groupings():
    assert issubclass(DocKind, StrEnum)
    assert DocKind.TASK == "task"
    assert isinstance(DocKind.TASK, str)
    assert str(DocKind.TASK) == "task"
    assert f"{DocKind.TASK}" == "task"

    for member in DocKind:
        assert member.value
        assert member.value == member.value.lower()
        assert is_known_kind(member)
        assert is_known_kind(member.value)

    assert LEGACY_KIND_ALIASES == {
        "light_job": DocKind.LIGHT_CPU,
        "agent_execution": DocKind.EXECUTION,
        "experiment_spec": DocKind.SPEC,
        "experiment_run": DocKind.RUN,
        "recovery_resume_outbox": DocKind.RECOVERY_OUTBOX,
        "recovery_child": DocKind.DECOMPOSITION_PART,
    }
    for alias, canonical in LEGACY_KIND_ALIASES.items():
        assert canonical in CANONICAL_KINDS
        assert is_known_kind(alias)
        assert normalize_kind(alias) is canonical

    assert normalize_kind("task") is DocKind.TASK
    assert normalize_kind(DocKind.OUTBOX) is DocKind.OUTBOX
    assert normalize_kind("fixture_custom") == "fixture_custom"
    assert not is_known_kind("fixture_custom")

    assert DocKind.SPEC in SPEC_KINDS and DocKind.EXPERIMENT_SPEC in SPEC_KINDS
    assert SPEC_KINDS <= IMMUTABLE_KINDS
    assert ACTIVE_RUN_KINDS == (DocKind.RUN, DocKind.EXPERIMENT_RUN)
    assert EXECUTION_KINDS == (DocKind.EXECUTION, DocKind.AGENT_EXECUTION)
    assert set(COMPLETION_DOC_KINDS) >= {DocKind.LINE, DocKind.TASK, DocKind.REPORT, DocKind.RUN, DocKind.EXPERIMENT_RUN, DocKind.LIGHT_CPU, DocKind.OUTBOX, DocKind.ARBITRATION_REQUEST}
    assert set(LIVENESS_DOC_KINDS) >= {DocKind.TASK, DocKind.LINE, DocKind.RUN, DocKind.EXPERIMENT_RUN, DocKind.LIGHT_CPU, DocKind.REPORT}
    assert set(RECOVERY_OUTBOX_KINDS) == {DocKind.RECOVERY_OUTBOX, DocKind.RECOVERY_RESUME_OUTBOX}
    assert DocKind.TASK in RECOVERY_CANCEL_KINDS
    assert DocKind.REPORT in EXPORT_ALL_KINDS
    assert DocKind.TASK in HOT_DOC_KINDS


def test_every_codebase_document_kind_is_registered_in_dockind():
    registered = {member.value for member in DocKind}
    store_files = {
        "backend/persistence/store.py",
        "backend/persistence/arbitration_store.py",
        "backend/persistence/runtime_recovery.py",
        "backend/persistence/discussion_store.py",
        "backend/persistence/completion.py",
    }
    discovered: dict[str, list[str]] = {}

    for root_name in ("backend", "apps"):
        for path in sorted((REPO_ROOT / root_name).rglob("*.py")):
            rel = path.relative_to(REPO_ROOT).as_posix()
            src = path.read_text(encoding="utf-8")
            tree = ast.parse(src, rel)
            for node in ast.walk(tree):
                if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)):
                    continue
                attr = node.func.attr
                rec = ast.unparse(node.func.value)
                arg = None
                if attr in {"_get", "_put"} and len(node.args) >= 2 and rec in {"self", "store", "self.store"}:
                    arg = node.args[1]
                elif attr == "_document" and len(node.args) >= 2:
                    arg = node.args[1]
                elif attr in {"get", "put", "list", "patch", "delete"} and len(node.args) >= 1:
                    if rec in {"store", "self.store", "engine.store"}:
                        arg = node.args[0]
                    elif rel in store_files and rec == "self":
                        arg = node.args[0]
                    elif rel in {"apps/api/main.py", "apps/api/export_views.py", "apps/api/arbitration_views.py"} and rec in {"s", "store"}:
                        arg = node.args[0]
                if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                    discovered.setdefault(arg.value, []).append(f"{rel}:{node.lineno}")

            for match in re.finditer(r"documents[^\n]*?kind\s*=\s*['\"]([a-zA-Z0-9_]+)['\"]", src):
                ln = src[:match.start()].count("\n") + 1
                discovered.setdefault(match.group(1), []).append(f"{rel}:{ln}")
            for match in re.finditer(r"documents[\s\S]{0,200}?kind\s+IN\s*\(([^)]+)\)", src):
                ln = src[:match.start()].count("\n") + 1
                for literal in re.findall(r"['\"]([a-zA-Z0-9_]+)['\"]", match.group(1)):
                    discovered.setdefault(literal, []).append(f"{rel}:{ln}")

    unregistered = {k: locs for k, locs in discovered.items() if k not in registered}
    assert not unregistered, f"Unregistered document kinds found: {unregistered}"

    # Refactored persistence and export modules must use DocKind constants, not raw strings.
    refactored_modules = [
        *store_files,
        "backend/persistence/conversation_views.py",
        "apps/api/export_views.py",
    ]
    for rel in refactored_modules:
        src = (REPO_ROOT / rel).read_text(encoding="utf-8")
        tree = ast.parse(src, rel)
        for node in ast.walk(tree):
            if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)):
                continue
            attr = node.func.attr
            rec = ast.unparse(node.func.value)
            arg = None
            if attr in {"_get", "_put"} and len(node.args) >= 2 and rec in {"self", "store", "self.store"}:
                arg = node.args[1]
            elif attr in {"get", "put", "list", "patch", "delete"} and len(node.args) >= 1 and rec in {"self", "store", "self.store"}:
                arg = node.args[0]
            assert not (isinstance(arg, ast.Constant) and isinstance(arg.value, str)), (
                f"Raw kind string literal {arg.value!r} remains at {rel}:{node.lineno}"
            )


def test_sqlite_version_schema_columns_and_query_plans(tmp_path):
    assert sqlite3.sqlite_version_info >= (3, 31, 0), f"SQLite {sqlite3.sqlite_version} too old"

    store = Store(tmp_path)
    control = _ConfirmingControl()
    project = store.create_project({"topic": "Index query plan test", "client_request_id": "plan-1"})
    rid = project["id"]
    store.start_project(rid)

    store.put(DocKind.TASK, "task-1", {
        "kind": "paper", "status": "pending", "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:01:00Z",
    }, rid)
    store.put(DocKind.EXECUTION, "exec-1", {
        "agent_id": "line-01/exploration/member-01", "status": "running", "session_id": "ar-sess-1",
        "conversation_id": "conv-1", "created_at": "2026-01-01T00:00:00Z",
    }, rid)
    store.put(DocKind.RUN, "run-1", {"state": "running", "created_at": "2026-01-01T00:00:00Z"}, rid)
    store.put(DocKind.EXPERIMENT_RUN, "exp-run-1", {"state": "running", "created_at": "2026-01-01T00:00:00Z"}, rid)
    store.put(DocKind.LIGHT_CPU, "lcpu-1", {"state": "running", "created_at": "2026-01-01T00:00:00Z"}, rid)
    store.put(DocKind.ALLOCATION, "alloc-1", {"state": "granted", "created_at": "2026-01-01T00:00:00Z"}, rid)
    store.put(DocKind.OUTBOX, "outbox-1", {"status": "pending", "dispatch_attempted_at": "2026-01-01T00:00:00Z"}, rid)
    store.put(DocKind.INBOX, "inbox-1", {
        "recipient_id": "line-01/critic/member-01", "message_kind": "communication", "status": "delivered",
    }, rid)
    store.put(DocKind.AGENT_INBOX_BATCH, "batch-1", {"agent_id": "line-01/critic/member-01", "items": []}, rid)
    store.put(DocKind.VERIFICATION, "ver-1", {"operation_id": "op-1", "passed": True}, rid)
    store.commit_report(rid, "rep-1", {"title": "Final", "created_at": "2026-01-01T00:00:00Z"}, control)

    with store.connect() as c:
        doc_cols = {row[1] for row in c.execute("PRAGMA table_xinfo(documents)").fetchall()}
        op_cols = {row[1] for row in c.execute("PRAGMA table_xinfo(business_operations)").fetchall()}
        assert "updated_at" in doc_cols
        assert "updated_at" in op_cols

        indexes = {row[0] for row in c.execute("SELECT name FROM sqlite_master WHERE type='index'").fetchall()}
        expected_indexes = {
            "idx_documents_research_kind",
            "idx_documents_task_status",
            "idx_documents_task_subkind",
            "idx_documents_execution_status",
            "idx_documents_execution_agent",
            "idx_documents_execution_session",
            "idx_documents_run_state",
            "idx_documents_experiment_run_state",
            "idx_documents_light_cpu_state",
            "idx_documents_allocation_state",
            "idx_documents_outbox_status",
            "idx_documents_inbox_recipient",
            "idx_documents_agent_inbox_batch",
            "idx_documents_report_status",
            "idx_documents_verification_op",
            "idx_business_operations_research_status",
            "idx_business_operations_status",
        }
        assert expected_indexes <= indexes

        cases = [
            (
                "idx_documents_research_kind",
                "SELECT data FROM documents WHERE research_id=? AND kind=? ORDER BY updated_at",
                (rid, DocKind.TASK),
            ),
            (
                "idx_documents_research_kind",
                "SELECT kind,data FROM documents WHERE research_id=? AND kind IN (?,?,?,?,?,?)",
                (rid, *LIVENESS_DOC_KINDS),
            ),
            (
                "idx_documents_task_status",
                f"SELECT data FROM documents WHERE kind='{DocKind.TASK}' AND research_id=? "
                "AND json_extract(data,'$.status')='pending' ORDER BY updated_at",
                (rid,),
            ),
            (
                "idx_documents_task_subkind",
                f"SELECT 1 FROM documents WHERE kind='{DocKind.TASK}' AND research_id=? "
                "AND json_extract(data,'$.kind')='paper' LIMIT 1",
                (rid,),
            ),
            (
                "idx_documents_execution_status",
                f"SELECT data FROM documents WHERE kind='{DocKind.EXECUTION}' AND research_id=? "
                "AND json_extract(data,'$.status')='running' ORDER BY updated_at",
                (rid,),
            ),
            (
                "idx_documents_execution_agent",
                f"SELECT data FROM documents WHERE kind='{DocKind.EXECUTION}' AND research_id=? "
                "AND json_extract(data,'$.agent_id')=?",
                (rid, "line-01/exploration/member-01"),
            ),
            (
                "idx_documents_execution_session",
                f"SELECT data FROM documents WHERE kind='{DocKind.EXECUTION}' AND json_extract(data,'$.session_id')=?",
                ("ar-sess-1",),
            ),
            (
                "idx_documents_run_state",
                f"SELECT data FROM documents WHERE kind='{DocKind.RUN}' AND research_id=? "
                "AND json_extract(data,'$.state')='running'",
                (rid,),
            ),
            (
                "idx_documents_experiment_run_state",
                f"SELECT data FROM documents WHERE kind='{DocKind.EXPERIMENT_RUN}' AND research_id=? "
                "AND json_extract(data,'$.state')='running'",
                (rid,),
            ),
            (
                "idx_documents_light_cpu_state",
                f"SELECT data FROM documents WHERE kind='{DocKind.LIGHT_CPU}' AND research_id=? "
                "AND json_extract(data,'$.state')='running'",
                (rid,),
            ),
            (
                "idx_documents_allocation_state",
                f"SELECT data FROM documents WHERE kind='{DocKind.ALLOCATION}' AND research_id=? "
                "AND json_extract(data,'$.state')='granted'",
                (rid,),
            ),
            (
                "idx_documents_outbox_status",
                "SELECT data,rowid,ROW_NUMBER() OVER (PARTITION BY research_id "
                "ORDER BY COALESCE(json_extract(data,'$.dispatch_attempted_at'),''),rowid) AS project_rank "
                f"FROM documents WHERE kind='{DocKind.OUTBOX}' AND json_extract(data,'$.status')='pending'",
                (),
            ),
            (
                "idx_documents_inbox_recipient",
                f"SELECT data FROM documents WHERE kind='{DocKind.INBOX}' AND research_id=? "
                "AND json_extract(data,'$.recipient_id')=? AND json_extract(data,'$.status')='delivered'",
                (rid, "line-01/critic/member-01"),
            ),
            (
                "idx_documents_agent_inbox_batch",
                f"SELECT data FROM documents WHERE kind='{DocKind.AGENT_INBOX_BATCH}' AND research_id=? "
                "AND json_extract(data,'$.agent_id')=?",
                (rid, "line-01/critic/member-01"),
            ),
            (
                "idx_documents_report_status",
                f"SELECT data FROM documents WHERE kind='{DocKind.REPORT}' AND research_id=? "
                "AND json_extract(data,'$.status')='completed' ORDER BY updated_at",
                (rid,),
            ),
            (
                "idx_documents_verification_op",
                f"SELECT data FROM documents WHERE kind='{DocKind.VERIFICATION}' AND research_id=? "
                "AND json_extract(data,'$.operation_id')=?",
                (rid, "op-1"),
            ),
            (
                "idx_business_operations_research_status",
                "SELECT id,kind,status FROM business_operations WHERE research_id=? AND status='applied' ORDER BY updated_at",
                (rid,),
            ),
            (
                "idx_business_operations_status",
                "SELECT * FROM business_operations WHERE status='pending_control_confirmation' ORDER BY rowid",
                (),
            ),
        ]

        for expected_index, sql, params in cases:
            plan = _plan_details(c, sql, params)
            joined = " | ".join(plan)
            assert expected_index in joined, f"Expected {expected_index} in plan for {sql!r}, got: {plan}"
            assert "SCAN documents" not in joined, f"Unexpected full table scan in plan: {plan}"
            assert "SCAN business_operations" not in joined, f"Unexpected full table scan in plan: {plan}"
            if expected_index == "idx_documents_outbox_status":
                assert "TEMP B-TREE" not in joined, f"Unexpected temp sort for outbox dispatch: {plan}"


def test_idempotent_schema_upgrade_on_preexisting_database(tmp_path):
    db_path = tmp_path / "business.sqlite"
    rid = "research-legacy-1"
    legacy_project = {
        "id": rid,
        "research_id": rid,
        "title": "Legacy Research",
        "topic": "Legacy topic",
        "status": "running",
        "mode": "demo",
        "version": 1,
        "control_generation": 1,
        "created_at": "2025-12-01T00:00:00Z",
    }

    # Build a pre-P2.4 database lacking updated_at columns and new indexes.
    c = sqlite3.connect(db_path)
    c.executescript(
        """
        PRAGMA journal_mode=WAL;
        CREATE TABLE research_projects (
            id TEXT PRIMARY KEY, client_request_id TEXT UNIQUE NOT NULL,
            status TEXT NOT NULL, version INTEGER NOT NULL, data TEXT NOT NULL);
        CREATE TABLE documents (
            kind TEXT NOT NULL, id TEXT NOT NULL, research_id TEXT,
            version INTEGER NOT NULL DEFAULT 1, data TEXT NOT NULL,
            PRIMARY KEY(kind,id), FOREIGN KEY(research_id) REFERENCES research_projects(id));
        CREATE INDEX idx_docs_project ON documents(kind,research_id);
        CREATE INDEX idx_docs_status ON documents(kind,json_extract(data,'$.status'),research_id);
        CREATE TABLE events (
            research_id TEXT NOT NULL, seq INTEGER NOT NULL, event_id TEXT UNIQUE NOT NULL,
            data TEXT NOT NULL, PRIMARY KEY(research_id,seq),
            FOREIGN KEY(research_id) REFERENCES research_projects(id));
        CREATE TABLE messages (
            cursor INTEGER PRIMARY KEY AUTOINCREMENT, message_id TEXT UNIQUE NOT NULL,
            research_id TEXT NOT NULL, conversation_id TEXT NOT NULL,
            source_system TEXT NOT NULL, source_event_id TEXT NOT NULL, data TEXT NOT NULL,
            UNIQUE(source_system,source_event_id), FOREIGN KEY(research_id) REFERENCES research_projects(id));
        CREATE TABLE message_stream_chunks (
            message_id TEXT NOT NULL, content_version INTEGER NOT NULL, chunk_id TEXT NOT NULL,
            content_hash TEXT NOT NULL, event_seq INTEGER,
            PRIMARY KEY(message_id,content_version,chunk_id),
            FOREIGN KEY(message_id) REFERENCES messages(message_id));
        CREATE TABLE business_operations (
            id TEXT PRIMARY KEY, research_id TEXT NOT NULL, kind TEXT NOT NULL,
            unique_key TEXT UNIQUE NOT NULL, content_hash TEXT NOT NULL,
            payload TEXT NOT NULL, status TEXT NOT NULL, receipt TEXT, result TEXT,
            FOREIGN KEY(research_id) REFERENCES research_projects(id));
        CREATE TABLE stop_sync (
            research_id TEXT NOT NULL, stop_id TEXT NOT NULL, PRIMARY KEY(research_id,stop_id));
        CREATE TABLE idempotency (
            scope TEXT NOT NULL, request_id TEXT NOT NULL, request_hash TEXT NOT NULL,
            result TEXT NOT NULL, PRIMARY KEY(scope,request_id));
        """
    )
    c.execute("INSERT INTO research_projects VALUES (?,?,?,?,?)", (rid, "req-legacy", "running", 1, json.dumps(legacy_project)))
    historical_docs = [
        ("line", f"{rid}:line-01", rid, 1, {"line_id": "line-01", "phase": "completed", "direction_epoch": 1}),
        ("task", "legacy-task", rid, 2, {"id": "legacy-task", "kind": "line", "status": "completed", "created_at": "2025-12-01T00:00:10Z"}),
        ("experiment_spec", "legacy-spec", rid, 1, {"question": "legacy", "fixed": {}, "metrics": ["acc"]}),
        ("experiment_run", "legacy-exp-run", rid, 1, {"state": "completed", "updated_at": "2025-12-01T00:05:00Z"}),
        ("recovery_resume_outbox", "legacy-wake", rid, 1, {"root_task_id": "legacy-task", "status": "pending", "created_at": "2025-12-01T00:06:00Z"}),
        ("light_cpu", "legacy-lcpu", rid, 1, {"state": "completed"}),
        ("allocation", "legacy-alloc", rid, 1, {"state": "released"}),
        ("outbox", "legacy-outbox", rid, 1, {"status": "delivered"}),
    ]
    for kind, doc_id, doc_rid, ver, payload in historical_docs:
        c.execute(
            "INSERT INTO documents(kind,id,research_id,version,data) VALUES (?,?,?,?,?)",
            (kind, doc_id, doc_rid, ver, json.dumps(payload)),
        )
    c.execute(
        "INSERT INTO business_operations VALUES (?,?,?,?,?,?,?,?,?)",
        ("op-legacy", rid, "report", "report:rep-legacy", "h1", "{}", "applied", "{}", '{"status":"completed"}'),
    )
    c.commit()
    c.close()

    # First and second Store initializations must succeed idempotently.
    store = Store(tmp_path)
    store_reopened = Store(tmp_path)

    # Historical records remain intact and readable by both raw strings and DocKind.
    assert store_reopened.get("task", "legacy-task")["status"] == "completed"
    assert store_reopened.get(DocKind.EXPERIMENT_RUN, "legacy-exp-run")["state"] == "completed"
    assert store_reopened.get(DocKind.RECOVERY_RESUME_OUTBOX, "legacy-wake")["status"] == "pending"
    assert store_reopened.get(DocKind.EXPERIMENT_SPEC, "legacy-spec")["question"] == "legacy"

    # Legacy experiment_spec immutability remains enforced.
    with pytest.raises(StoreError) as exc_info:
        store_reopened.put("experiment_spec", "legacy-spec", {"question": "mutated", "fixed": {}, "metrics": ["acc"]}, rid)
    assert exc_info.value.code == "immutable_evidence"

    # Virtual generated updated_at backfills transparently for pre-existing rows,
    # and new business_operations writes populate updated_at cleanly.
    with store_reopened.connect() as conn:
        row = conn.execute(
            "SELECT updated_at FROM documents WHERE kind='experiment_run' AND id='legacy-exp-run'"
        ).fetchone()
        assert row["updated_at"] == "2025-12-01T00:05:00Z"

        legacy_op = conn.execute("SELECT status, updated_at FROM business_operations WHERE id='op-legacy'").fetchone()
        assert legacy_op["status"] == "applied"
        assert legacy_op["updated_at"] is None

    control = _ConfirmingControl()
    res = store_reopened.commit_report(rid, "rep-after-upgrade", {"title": "New"}, control)
    assert res["status"] == "completed"
    with store_reopened.connect() as conn:
        upgraded_op = conn.execute(
            "SELECT status, updated_at FROM business_operations WHERE unique_key=?",
            ("report:rep-after-upgrade",),
        ).fetchone()
        assert upgraded_op["status"] == "applied"
        assert upgraded_op["updated_at"] is not None
