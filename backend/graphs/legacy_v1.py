"""Lightweight coordinator for legacy v1 discussion, arbitration, and recovery paths."""
from __future__ import annotations


LEGACY_V1_DOCUMENT_KINDS = (
    "arbitration_request",
    "dependency_wait",
    "dependency_block",
    "decomposition_plan",
    "decomposition_part",
    "recovery_resume_outbox",
    "recovery_outbox",
    "recovery_evidence",
    "recovery_wait",
    "recovery_chain",
    "arbitration_migration",
)

LEGACY_V1_ARBITRATION_VIEW_KINDS = (
    "arbitration_request",
    "decomposition_part",
    "dependency_block",
    "dependency_wait",
)

LEGACY_V1_TASK_KINDS = ("decomposition_part", "recovery_role")

LEGACY_V1_FAILED_TASK_CODES = (
    "decision_blocked",
    "design_deadlock",
    "invalid_group_decision",
    "invalid_boss_assignment",
    "invalid_output",
    "model_output_truncated",
    "arbitration_needs_external_input",
)


def clean_context(value):
    """Exclude capabilities and credentials before freezing model input."""
    if isinstance(value, dict):
        return {
            k: clean_context(v)
            for k, v in value.items()
            if not any(s in k.lower() for s in ("api_key", "secret", "capability", "authorization", "credential_ref"))
        }
    if isinstance(value, (list, tuple)):
        return [clean_context(v) for v in value]
    return value


def revision_roles(request, context):
    """Only the engine's named critic-to-exploration route can cross a group boundary."""
    role = context.get("role") or context.get("original_context", {}).get("role")
    roles = [role] if role else []
    if (
        request.get("scope_kind") == "discussion"
        and request.get("line_id")
        and role == "critic"
        and request.get("reason_code") in {"design_deadlock", "decision_blocked"}
        and context.get("revision_routes", {}).get("exploration") == "revise_exploration"
        and context.get("task", {}).get("exploration")
    ):
        roles.append("exploration")
    return roles


def _is_v1_task(task: dict, *, include_failed_tasks: bool = False) -> bool:
    if task.get("kind") in LEGACY_V1_TASK_KINDS or task.get("status") == "waiting_recovery":
        return True
    if task.get("recovery_marker") is not None or task.get("dependency_recovery_id") is not None:
        return True
    payload = task.get("payload") or {}
    if payload.get("dependency_wait_id") is not None:
        return True
    protocol = payload.get("discussion_protocol", task.get("discussion_protocol"))
    if protocol is not None and protocol not in {2, "2", "v2"}:
        return True
    if include_failed_tasks and task.get("status") == "failed":
        code = (task.get("error") or {}).get("code")
        if code in LEGACY_V1_FAILED_TASK_CODES:
            return True
    return False


def has_legacy_v1_records(
    store,
    research_id: str | None = None,
    *,
    kinds: tuple[str, ...] = LEGACY_V1_DOCUMENT_KINDS,
) -> bool:
    """Return True if any document of the given legacy v1 kinds exists."""
    connect = getattr(store, "connect", None)
    if callable(connect):
        placeholders = ",".join("?" for _ in kinds)
        sql = f"SELECT 1 FROM documents WHERE kind IN ({placeholders})"
        params: list[object] = list(kinds)
        if research_id is not None:
            sql += " AND research_id=?"
            params.append(research_id)
        sql += " LIMIT 1"
        with connect() as c:
            return c.execute(sql, params).fetchone() is not None
    return any(bool(store.list(kind, research_id)) for kind in kinds)


def has_legacy_v1_arbitrations(store, research_id: str) -> bool:
    """Fast read-only predicate for v1 arbitration projection views."""
    return has_legacy_v1_records(store, research_id, kinds=LEGACY_V1_ARBITRATION_VIEW_KINDS)


def has_legacy_v1_activity(store, research_id: str | None = None, *, include_failed_tasks: bool = False) -> bool:
    """Fast indexed check whether any persisted or active legacy v1 records or tasks exist."""
    connect = getattr(store, "connect", None)
    if callable(connect):
        placeholders = ",".join("?" for _ in LEGACY_V1_DOCUMENT_KINDS)
        scope_clause = " AND research_id=?" if research_id is not None else ""
        doc_params: list[object] = list(LEGACY_V1_DOCUMENT_KINDS)
        if research_id is not None:
            doc_params.append(research_id)
        doc_sql = f"SELECT 1 FROM documents WHERE kind IN ({placeholders}){scope_clause} LIMIT 1"

        task_params: list[object] = [research_id] if research_id is not None else []
        waiting_sql = (
            f"SELECT 1 FROM documents WHERE kind='task' AND json_extract(data,'$.status')='waiting_recovery'"
            f"{scope_clause} LIMIT 1"
        )
        failed_sql = None
        failed_params: list[object] = []
        if include_failed_tasks:
            code_placeholders = ",".join("?" for _ in LEGACY_V1_FAILED_TASK_CODES)
            failed_sql = (
                f"SELECT 1 FROM documents WHERE kind='task' AND json_extract(data,'$.status')='failed'"
                f"{scope_clause} AND json_extract(data,'$.error.code') IN ({code_placeholders}) LIMIT 1"
            )
            failed_params = ([research_id] if research_id is not None else []) + list(LEGACY_V1_FAILED_TASK_CODES)
        task_sql = (
            f"SELECT 1 FROM documents WHERE kind='task'{scope_clause} AND ("
            "json_extract(data,'$.kind') IN ('decomposition_part','recovery_role') "
            "OR json_extract(data,'$.payload.dependency_wait_id') IS NOT NULL "
            "OR (json_extract(data,'$.payload.discussion_protocol') IS NOT NULL "
            "AND json_extract(data,'$.payload.discussion_protocol') NOT IN (2,'2','v2')) "
            "OR (json_extract(data,'$.discussion_protocol') IS NOT NULL "
            "AND json_extract(data,'$.discussion_protocol') NOT IN (2,'2','v2')) "
            "OR json_extract(data,'$.recovery_marker') IS NOT NULL "
            "OR json_extract(data,'$.dependency_recovery_id') IS NOT NULL"
            ") LIMIT 1"
        )
        with connect() as c:
            if c.execute(doc_sql, doc_params).fetchone() is not None:
                return True
            if c.execute(waiting_sql, task_params).fetchone() is not None:
                return True
            if failed_sql is not None and c.execute(failed_sql, failed_params).fetchone() is not None:
                return True
            if c.execute(task_sql, task_params).fetchone() is not None:
                return True
        return False

    if has_legacy_v1_records(store, research_id, kinds=LEGACY_V1_DOCUMENT_KINDS):
        return True
    return any(_is_v1_task(task, include_failed_tasks=include_failed_tasks) for task in store.list("task", research_id))


class LegacyV1Bridge:
    """Lazy loader for legacy v1 arbitration, dependency, and decomposition services."""

    def __init__(self, engine):
        self.engine = engine
        self._arbitration = None
        self._dependencies = None
        self._decompositions = None

    @property
    def arbitration(self):
        if self._arbitration is None:
            from backend.graphs.arbitration import ArbitrationService
            self._arbitration = ArbitrationService(self.engine)
        return self._arbitration

    @arbitration.setter
    def arbitration(self, value):
        self._arbitration = value

    @property
    def dependencies(self):
        if self._dependencies is None:
            from backend.graphs.dependencies import DependencyService
            self._dependencies = DependencyService(self.engine)
        return self._dependencies

    @dependencies.setter
    def dependencies(self, value):
        self._dependencies = value

    @property
    def decompositions(self):
        if self._decompositions is None:
            from backend.graphs.decomposition import DecompositionService
            self._decompositions = DecompositionService(self.engine)
        return self._decompositions

    @decompositions.setter
    def decompositions(self, value):
        self._decompositions = value
