"""Idempotent SQLite schema and hot-entity index initialization."""
from __future__ import annotations

import sqlite3

from backend.persistence.event_views import ACTIVITY_FILTER
from backend.persistence.kinds import DocKind


_TABLE_DDL: tuple[str, ...] = (
    """CREATE TABLE IF NOT EXISTS research_projects (
        id TEXT PRIMARY KEY,
        client_request_id TEXT UNIQUE NOT NULL,
        status TEXT NOT NULL,
        version INTEGER NOT NULL,
        data TEXT NOT NULL
    )""",
    """CREATE TABLE IF NOT EXISTS documents (
        kind TEXT NOT NULL,
        id TEXT NOT NULL,
        research_id TEXT,
        version INTEGER NOT NULL DEFAULT 1,
        data TEXT NOT NULL,
        updated_at TEXT GENERATED ALWAYS AS (
            COALESCE(json_extract(data,'$.updated_at'), json_extract(data,'$.created_at'))
        ) VIRTUAL,
        PRIMARY KEY(kind,id),
        FOREIGN KEY(research_id) REFERENCES research_projects(id)
    )""",
    """CREATE TABLE IF NOT EXISTS events (
        research_id TEXT NOT NULL,
        seq INTEGER NOT NULL,
        event_id TEXT UNIQUE NOT NULL,
        data TEXT NOT NULL,
        PRIMARY KEY(research_id,seq),
        FOREIGN KEY(research_id) REFERENCES research_projects(id)
    )""",
    """CREATE TABLE IF NOT EXISTS messages (
        cursor INTEGER PRIMARY KEY AUTOINCREMENT,
        message_id TEXT UNIQUE NOT NULL,
        research_id TEXT NOT NULL,
        conversation_id TEXT NOT NULL,
        source_system TEXT NOT NULL,
        source_event_id TEXT NOT NULL,
        data TEXT NOT NULL,
        UNIQUE(source_system,source_event_id),
        FOREIGN KEY(research_id) REFERENCES research_projects(id)
    )""",
    """CREATE TABLE IF NOT EXISTS message_stream_chunks (
        message_id TEXT NOT NULL,
        content_version INTEGER NOT NULL,
        chunk_id TEXT NOT NULL,
        content_hash TEXT NOT NULL,
        event_seq INTEGER,
        PRIMARY KEY(message_id,content_version,chunk_id),
        FOREIGN KEY(message_id) REFERENCES messages(message_id)
    )""",
    """CREATE TABLE IF NOT EXISTS business_operations (
        id TEXT PRIMARY KEY,
        research_id TEXT NOT NULL,
        kind TEXT NOT NULL,
        unique_key TEXT UNIQUE NOT NULL,
        content_hash TEXT NOT NULL,
        payload TEXT NOT NULL,
        status TEXT NOT NULL,
        receipt TEXT,
        result TEXT,
        updated_at TEXT,
        FOREIGN KEY(research_id) REFERENCES research_projects(id)
    )""",
    """CREATE TABLE IF NOT EXISTS stop_sync (
        research_id TEXT NOT NULL,
        stop_id TEXT NOT NULL,
        PRIMARY KEY(research_id,stop_id)
    )""",
    """CREATE TABLE IF NOT EXISTS idempotency (
        scope TEXT NOT NULL,
        request_id TEXT NOT NULL,
        request_hash TEXT NOT NULL,
        result TEXT NOT NULL,
        PRIMARY KEY(scope,request_id)
    )""",
)

_COLUMN_MIGRATIONS: tuple[tuple[str, str, str], ...] = (
    (
        "documents",
        "updated_at",
        "TEXT GENERATED ALWAYS AS (COALESCE(json_extract(data,'$.updated_at'), json_extract(data,'$.created_at'))) VIRTUAL",
    ),
    (
        "business_operations",
        "updated_at",
        "TEXT",
    ),
)

_INDEX_DDL: tuple[str, ...] = (
    # Baseline indexes preserved for existing query compatibility
    "CREATE INDEX IF NOT EXISTS idx_docs_project ON documents(kind,research_id)",
    "CREATE INDEX IF NOT EXISTS idx_docs_status ON documents(kind,json_extract(data,'$.status'),research_id)",
    "CREATE INDEX IF NOT EXISTS idx_messages_conversation ON messages(conversation_id,cursor)",
    "CREATE INDEX IF NOT EXISTS idx_messages_project ON messages(research_id,cursor)",
    "CREATE INDEX IF NOT EXISTS idx_messages_edge ON messages(research_id,json_extract(data,'$.edge_id'),cursor)",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_message_stream_source ON messages("
    "COALESCE(json_extract(data,'$.stream_source_system'),json_extract(data,'$.source_system')),"
    "json_extract(data,'$.stream_source_event_id')) WHERE json_extract(data,'$.streaming_message')=1",
    "CREATE INDEX IF NOT EXISTS idx_events_message ON events(research_id,json_extract(data,'$.payload.message_id'),seq)",
    "CREATE INDEX IF NOT EXISTS idx_events_type ON events(research_id,json_extract(data,'$.type'),seq)",
    f"CREATE INDEX IF NOT EXISTS idx_events_activity ON events(research_id,seq) WHERE {ACTIVITY_FILTER}",
    f"CREATE UNIQUE INDEX IF NOT EXISTS idx_arbitration_request_key ON documents(json_extract(data,'$.request_key')) "
    f"WHERE kind='{DocKind.ARBITRATION_REQUEST}' AND json_extract(data,'$.request_key') IS NOT NULL",
    f"CREATE INDEX IF NOT EXISTS idx_arbitration_scope ON documents(research_id,json_extract(data,'$.scope_id'),json_extract(data,'$.status')) "
    f"WHERE kind='{DocKind.ARBITRATION_REQUEST}'",

    # P2.4 leading research_id + hot-entity partial/expression indexes on documents
    "CREATE INDEX IF NOT EXISTS idx_documents_research_kind ON documents(research_id, kind, updated_at)",
    f"CREATE INDEX IF NOT EXISTS idx_documents_task_status ON documents(research_id, json_extract(data,'$.status'), updated_at) "
    f"WHERE kind='{DocKind.TASK}'",
    f"CREATE INDEX IF NOT EXISTS idx_documents_task_subkind ON documents(research_id, json_extract(data,'$.kind'), json_extract(data,'$.status')) "
    f"WHERE kind='{DocKind.TASK}'",
    f"CREATE INDEX IF NOT EXISTS idx_documents_execution_status ON documents(research_id, json_extract(data,'$.status'), updated_at) "
    f"WHERE kind='{DocKind.EXECUTION}'",
    f"CREATE INDEX IF NOT EXISTS idx_documents_execution_agent ON documents(research_id, json_extract(data,'$.agent_id'), json_extract(data,'$.status')) "
    f"WHERE kind='{DocKind.EXECUTION}'",
    f"CREATE INDEX IF NOT EXISTS idx_documents_execution_session ON documents(json_extract(data,'$.session_id'), research_id) "
    f"WHERE kind='{DocKind.EXECUTION}' AND json_extract(data,'$.session_id') IS NOT NULL",
    f"CREATE INDEX IF NOT EXISTS idx_documents_run_state ON documents(research_id, json_extract(data,'$.state'), updated_at) "
    f"WHERE kind='{DocKind.RUN}'",
    f"CREATE INDEX IF NOT EXISTS idx_documents_experiment_run_state ON documents(research_id, json_extract(data,'$.state'), updated_at) "
    f"WHERE kind='{DocKind.EXPERIMENT_RUN}'",
    f"CREATE INDEX IF NOT EXISTS idx_documents_light_cpu_state ON documents(research_id, json_extract(data,'$.state'), updated_at) "
    f"WHERE kind='{DocKind.LIGHT_CPU}'",
    f"CREATE INDEX IF NOT EXISTS idx_documents_allocation_state ON documents(research_id, json_extract(data,'$.state'), updated_at) "
    f"WHERE kind='{DocKind.ALLOCATION}'",
    f"CREATE INDEX IF NOT EXISTS idx_documents_outbox_status ON documents(json_extract(data,'$.status'), research_id, COALESCE(json_extract(data,'$.dispatch_attempted_at'),'')) "
    f"WHERE kind='{DocKind.OUTBOX}'",
    f"CREATE INDEX IF NOT EXISTS idx_documents_inbox_recipient ON documents(research_id, json_extract(data,'$.recipient_id'), json_extract(data,'$.status')) "
    f"WHERE kind='{DocKind.INBOX}'",
    f"CREATE INDEX IF NOT EXISTS idx_documents_agent_inbox_batch ON documents(research_id, json_extract(data,'$.agent_id'), updated_at) "
    f"WHERE kind='{DocKind.AGENT_INBOX_BATCH}'",
    f"CREATE INDEX IF NOT EXISTS idx_documents_report_status ON documents(research_id, json_extract(data,'$.status'), updated_at) "
    f"WHERE kind='{DocKind.REPORT}'",
    f"CREATE INDEX IF NOT EXISTS idx_documents_verification_op ON documents(research_id, json_extract(data,'$.operation_id')) "
    f"WHERE kind='{DocKind.VERIFICATION}'",

    # P2.4 indexes on business_operations
    "CREATE INDEX IF NOT EXISTS idx_business_operations_research_status ON business_operations(research_id, status, updated_at)",
    "CREATE INDEX IF NOT EXISTS idx_business_operations_status ON business_operations(status)",
)


def _ensure_column(c: sqlite3.Connection, table: str, column: str, definition: str) -> None:
    """Add a missing column to an existing table without disturbing existing rows."""
    # table_xinfo includes VIRTUAL generated columns, unlike table_info.
    columns = {row[1] for row in c.execute(f"PRAGMA table_xinfo({table})").fetchall()}
    if column not in columns:
        c.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")


def ensure_wal(c: sqlite3.Connection) -> None:
    """Enable SQLite WAL journal mode outside a transaction."""
    c.execute("PRAGMA journal_mode=WAL")


def init_schema(c: sqlite3.Connection) -> None:
    """Create tables, apply additive column upgrades, and build indexes idempotently."""
    for statement in _TABLE_DDL:
        c.execute(statement)
    for table, column, definition in _COLUMN_MIGRATIONS:
        _ensure_column(c, table, column, definition)
    for statement in _INDEX_DDL:
        c.execute(statement)
