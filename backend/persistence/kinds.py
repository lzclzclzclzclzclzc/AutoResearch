"""Unified document kind registry, canonical groupings, and legacy alias normalization."""
from __future__ import annotations

from enum import StrEnum


class DocKind(StrEnum):
    """Registered document ``kind`` discriminators stored in SQLite ``documents``.

    Most members are canonical kinds written by active production code.
    Explicit legacy/mirror members (``AGENT_EXECUTION``, ``EXPERIMENT_SPEC``,
    ``EXPERIMENT_RUN``, ``RECOVERY_RESUME_OUTBOX``, ``RECOVERY_CHILD``) are
    kept in ``DocKind`` for backwards-compatible persistence reads and
    auditing, while ``LEGACY_KIND_ALIASES`` records their canonical targets.
    """

    # Core project, topology, settings, and scheduling entities
    SETTINGS = "settings"
    PROVIDER = "provider"
    TOPOLOGY = "topology"
    AGENT = "agent"
    LINE = "line"
    CYCLE = "cycle"
    TASK = "task"
    SYSTEM = "system"

    # API commands, exports, and credential lifecycle markers
    COMMAND = "command"
    EXPORT = "export"
    CREDENTIAL_DELETE = "credential_delete"

    # Execution, runtime session, generation budget, and watchdog state
    EXECUTION = "execution"
    AGENT_EXECUTION = "agent_execution"  # Legacy dead alias for EXECUTION
    DSH_SESSION = "dsh_session"
    GENERATION_BUDGET = "generation_budget"
    TURN_FAILURE = "turn_failure"
    MODEL_RESPONSE_RETRY = "model_response_retry"
    WATCHDOG_EVENT = "watchdog_event"
    WATCHDOG_ACTION = "watchdog_action"
    WATCHDOG_SCHEDULE = "watchdog_schedule"

    # Specs, implementations, resource allocations, runs, and monitors
    SPEC = "spec"
    EXPERIMENT_SPEC = "experiment_spec"  # Legacy alias for SPEC
    SPEC_REVISION_REQUEST = "spec_revision_request"
    LINE_INSTRUCTION = "line_instruction"
    EXPERIMENT_INPUT = "experiment_input"
    IMPLEMENTATION = "implementation"
    IMPLEMENTATION_CONFIG_REPAIR = "implementation_config_repair"
    IMPLEMENTATION_RECOVERY = "implementation_recovery"
    ALLOCATION = "allocation"
    RUN = "run"
    EXPERIMENT_RUN = "experiment_run"  # Runner projection mirror of RUN
    LIGHT_CPU = "light_cpu"
    RESOURCE_FEEDBACK = "resource_feedback"
    RUN_ASSESSMENT = "run_assessment"
    RUN_MONITOR = "run_monitor"
    RUN_MONITOR_CURSOR = "run_monitor_cursor"
    RUN_MONITOR_OBSERVER = "run_monitor_observer"
    RUN_MONITOR_WINDOW = "run_monitor_window"
    RUN_STOP_INTENT = "run_stop_intent"

    # Submissions, verifications, artifacts, and reports
    SUBMISSION = "submission"
    SUBMISSION_ARCHIVE = "submission_archive"
    VERIFICATION = "verification"
    VERIFICATION_ARCHIVE = "verification_archive"
    ARTIFACT = "artifact"
    REPORT = "report"
    REPORT_SNAPSHOT = "report_snapshot"

    # Conversations, durable messaging, inbox/outbox, and discussions
    CONVERSATION = "conversation"
    OUTBOX = "outbox"
    INBOX = "inbox"
    MESSAGE_DELIVERY = "message_delivery"
    AGENT_INBOX_BATCH = "agent_inbox_batch"
    COMMUNICATION_STATE = "communication_state"
    DISCUSSION = "discussion"
    DISCUSSION_STATE = "discussion_state"
    DISCUSSION_HANDOFF = "discussion_handoff"
    DISCUSSION_FINALIZATION = "discussion_finalization"
    DISCUSSION_FINALIZATION_SNAPSHOT = "discussion_finalization_snapshot"
    DISCUSSION_MODEL_CALL = "discussion_model_call"
    DISCUSSION_ORDER = "discussion_order"
    DISCUSSION_SELECTION = "discussion_selection"

    # Boss decisions, operations, and shared memory
    BOSS_DECISION = "boss_decision"
    BOSS_EFFECTS = "boss_effects"
    BOSS_MEMORY_CONTEXT = "boss_memory_context"
    BOSS_OPERATION = "boss_operation"
    BOSS_OPERATION_PLAN = "boss_operation_plan"
    BOSS_RECONSIDERATION = "boss_reconsideration"
    MEMORY_NODE = "memory_node"
    MEMORY_VERSION = "memory_version"
    MEMORY_RETRY = "memory_retry"
    MEMORY_RETRY_STOP = "memory_retry_stop"

    # Arbitration, recovery chains, dependencies, and task decomposition
    ARBITRATION_REQUEST = "arbitration_request"
    ARBITRATION_SNAPSHOT = "arbitration_snapshot"
    ARBITRATION_SCOPE = "arbitration_scope"
    ARBITRATION_DECISION = "arbitration_decision"
    ARBITRATION_EFFECT = "arbitration_effect"
    ARBITRATION_MIGRATION = "arbitration_migration"
    RECOVERY_CHAIN = "recovery_chain"
    RECOVERY_CHILD = "recovery_child"  # Historical alias for DECOMPOSITION_PART
    RECOVERY_WAIT = "recovery_wait"
    DEPENDENCY_WAIT = "dependency_wait"
    DECOMPOSITION_PLAN = "decomposition_plan"
    DECOMPOSITION_PART = "decomposition_part"
    RECOVERY_EVIDENCE = "recovery_evidence"
    RECOVERY_OUTBOX = "recovery_outbox"
    RECOVERY_RESUME_OUTBOX = "recovery_resume_outbox"  # Decomposition wakeup alias for RECOVERY_OUTBOX
    RECOVERY_REVISION = "recovery_revision"


# Explicit historical/drifted names -> canonical DocKind targets.
LEGACY_KIND_ALIASES: dict[str, DocKind] = {
    "light_job": DocKind.LIGHT_CPU,
    "agent_execution": DocKind.EXECUTION,
    "experiment_spec": DocKind.SPEC,
    "experiment_run": DocKind.RUN,
    "recovery_resume_outbox": DocKind.RECOVERY_OUTBOX,
    "recovery_child": DocKind.DECOMPOSITION_PART,
}

_DOC_KIND_VALUES: frozenset[str] = frozenset(member.value for member in DocKind)

CANONICAL_KINDS: frozenset[DocKind] = frozenset(
    member for member in DocKind if member.value not in LEGACY_KIND_ALIASES
)

SPEC_KINDS: frozenset[DocKind] = frozenset({
    DocKind.SPEC,
    DocKind.EXPERIMENT_SPEC,
})

IMMUTABLE_KINDS: frozenset[DocKind] = frozenset({
    DocKind.SUBMISSION,
    DocKind.SPEC,
    DocKind.EXPERIMENT_SPEC,
    DocKind.MEMORY_VERSION,
    DocKind.VERIFICATION,
    DocKind.REPORT_SNAPSHOT,
    DocKind.ARBITRATION_SNAPSHOT,
    DocKind.ARBITRATION_DECISION,
    DocKind.ARBITRATION_EFFECT,
    DocKind.DISCUSSION_FINALIZATION_SNAPSHOT,
})

ACTIVE_RUN_KINDS: tuple[DocKind, ...] = (
    DocKind.RUN,
    DocKind.EXPERIMENT_RUN,
)

EXECUTION_KINDS: tuple[DocKind, ...] = (
    DocKind.EXECUTION,
    DocKind.AGENT_EXECUTION,
)

COMPLETION_DOC_KINDS: tuple[DocKind, ...] = (
    DocKind.LINE,
    DocKind.TASK,
    DocKind.REPORT,
    DocKind.RUN,
    DocKind.EXPERIMENT_RUN,
    DocKind.LIGHT_CPU,
    DocKind.OUTBOX,
    DocKind.ARBITRATION_REQUEST,
)

LIVENESS_DOC_KINDS: tuple[DocKind, ...] = (
    DocKind.TASK,
    DocKind.LINE,
    DocKind.RUN,
    DocKind.EXPERIMENT_RUN,
    DocKind.LIGHT_CPU,
    DocKind.REPORT,
)

RECOVERY_OUTBOX_KINDS: tuple[DocKind, ...] = (
    DocKind.RECOVERY_OUTBOX,
    DocKind.RECOVERY_RESUME_OUTBOX,
)

RECOVERY_CANCEL_KINDS: tuple[DocKind, ...] = (
    DocKind.ARBITRATION_REQUEST,
    DocKind.RECOVERY_CHAIN,
    DocKind.RECOVERY_CHILD,
    DocKind.RECOVERY_WAIT,
    DocKind.DEPENDENCY_WAIT,
    DocKind.DECOMPOSITION_PLAN,
    DocKind.DECOMPOSITION_PART,
    DocKind.RECOVERY_EVIDENCE,
    DocKind.RECOVERY_RESUME_OUTBOX,
    DocKind.RECOVERY_OUTBOX,
    DocKind.TASK,
)

EXPORT_ALL_KINDS: tuple[DocKind, ...] = (
    DocKind.SUBMISSION,
    DocKind.SPEC,
    DocKind.VERIFICATION,
    DocKind.BOSS_DECISION,
    DocKind.REPORT,
    DocKind.MEMORY_NODE,
    DocKind.MEMORY_VERSION,
)

HOT_DOC_KINDS: frozenset[DocKind] = frozenset({
    DocKind.TASK,
    DocKind.EXECUTION,
    DocKind.RUN,
    DocKind.EXPERIMENT_RUN,
    DocKind.LIGHT_CPU,
    DocKind.ALLOCATION,
    DocKind.OUTBOX,
    DocKind.INBOX,
    DocKind.AGENT_INBOX_BATCH,
    DocKind.REPORT,
})


def is_known_kind(kind: str) -> bool:
    """Return True if ``kind`` is a registered ``DocKind`` or legacy alias."""
    value = str(kind)
    return value in _DOC_KIND_VALUES or value in LEGACY_KIND_ALIASES


def normalize_kind(kind: str) -> DocKind | str:
    """Resolve legacy/drifted kind aliases to their canonical ``DocKind``.

    Unknown custom kinds (e.g. test fixtures) are returned unchanged so callers
    remain backwards-compatible while canonicalizing known aliases.
    """
    value = str(kind)
    if value in LEGACY_KIND_ALIASES:
        return LEGACY_KIND_ALIASES[value]
    if value in _DOC_KIND_VALUES:
        return DocKind(value)
    return kind
