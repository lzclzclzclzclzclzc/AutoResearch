"""Regression tests for P1.6 worker poison-pill isolation, recovery isolation, and Control split-brain."""
from __future__ import annotations

import hashlib
import json
import time
from types import SimpleNamespace

import pytest

from backend.persistence.primitives import StoreError, canonical, new_id, now
from backend.persistence.store import Store
from backend.runtime.control import ControlSupervisor, ControlUnavailable
from backend.runtime.worker import (
    drain_deferred_retries,
    reconcile_projects,
    reconcile_worker_executions,
    sync_control_stops,
)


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

    def status(self, research_id):
        return {"unfinished": [], "allowed": True}

    def complete_execution(self, execution_id):
        return {"state": "finished"}


def _start_project(store: Store, name: str, *, deadline_at: str | None = None):
    project = store.start_project(
        store.create_project({"topic": name, "client_request_id": name, "mode": "demo"})["id"]
    )
    if deadline_at is not None:
        project = store.update_project(project["id"], deadline_at=deadline_at)
    for task in store.pending_tasks():
        if task["research_id"] == project["id"]:
            store.finish_task(task["id"], result={})
    return project


@pytest.mark.asyncio
async def test_deferred_retries_evicts_poison_pills_and_keeps_transient_failures(tmp_path):
    store = Store(tmp_path)
    control = _ConfirmingControl()

    expired = _start_project(store, "expired", deadline_at="2000-01-01T00:00:00Z")
    expired_task = store.add_task(expired["id"], "paper", {}, "expired-task")
    store.claim_task(expired_task["id"], "old-worker")

    stale = _start_project(store, "stale")
    stale_task = store.add_task(stale["id"], "paper", {}, "stale-task")
    stale_task = store.claim_task(stale_task["id"], "old-worker")
    stale_task = store.patch("task", stale_task["id"], control_generation=1)
    store.update_project(stale["id"], control_generation=2)

    busy_project = _start_project(store, "busy")
    busy_task = store.add_task(busy_project["id"], "paper", {}, "busy-task")
    busy_task = store.claim_task(busy_task["id"], "old-worker")

    healthy = _start_project(store, "healthy")
    healthy_task = store.add_task(healthy["id"], "paper", {}, "healthy-task")
    healthy_task = store.claim_task(healthy_task["id"], "old-worker")

    original_retry = store.retry_task

    def flaky_retry(task_id, code, message, *, delay_seconds=1):
        if task_id == busy_task["id"]:
            raise StoreError("storage_busy", "busy", 503)
        return original_retry(task_id, code, message, delay_seconds=delay_seconds)

    store.retry_task = flaky_retry

    deferred = {
        "corrupt-task": ({"id": "corrupt-task"}, ("storage_busy", "corrupt")),
        "missing-project-task": (
            {"id": "missing-project-task", "research_id": "missing-rid"},
            ("storage_busy", "missing"),
        ),
        expired_task["id"]: (expired_task, ("storage_busy", "expired")),
        stale_task["id"]: (stale_task, ("storage_busy", "stale")),
        busy_task["id"]: (busy_task, ("storage_busy", "transient")),
        healthy_task["id"]: (healthy_task, ("storage_busy", "healthy")),
    }

    await drain_deferred_retries(store, control, deferred)

    # Permanent poison pills are dropped; transient busy task stays queued for retry.
    assert set(deferred.keys()) == {busy_task["id"]}
    # Healthy task still transitioned to retry_wait in the same pass.
    assert store.get("task", healthy_task["id"])["status"] == "retry_wait"


@pytest.mark.asyncio
async def test_reconcile_projects_isolates_failing_project_from_healthy_projects(tmp_path):
    store = Store(tmp_path)
    control = _ConfirmingControl()

    healthy = _start_project(store, "healthy-liveness")
    for line in store.lines(healthy["id"]):
        store.update_line(healthy["id"], line["line_id"], phase="blocked", error={"code": "fixture"})

    pausing = _start_project(store, "pausing-project")
    store.update_project(pausing["id"], status="pausing")

    expired = _start_project(store, "expired-liveness", deadline_at="2000-01-01T00:00:00Z")

    # Confirm expired project actually raises during direct reconcile_project_liveness.
    with pytest.raises(StoreError) as exc_info:
        store.reconcile_project_liveness(expired["id"])
    assert exc_info.value.code == "deadline_reached"

    # reconcile_projects must isolate the failure and reconcile all other projects.
    await reconcile_projects(store, control)

    assert store.project(healthy["id"])["status"] == "blocked"
    assert store.project(healthy["id"])["blocked_reason"] == "all_lines_blocked"
    assert store.project(pausing["id"])["status"] == "paused"


def test_recover_confirmed_operations_isolates_corrupt_and_busy_rows(tmp_path, monkeypatch):
    store = Store(tmp_path)
    control = _ConfirmingControl()

    first_proj = _start_project(store, "bad-ops")
    second_proj = _start_project(store, "good-ops")

    # 1. Corrupt JSON payload operation (confirmed receipt exists).
    bad_json_id = new_id("operation")
    bad_json_payload = "{not-valid-json"
    bad_json_hash = hashlib.sha256(canonical(bad_json_payload).encode()).hexdigest()
    with store.connect(True) as c:
        c.execute(
            "INSERT INTO business_operations(id,research_id,kind,unique_key,content_hash,payload,status,receipt,result,updated_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                bad_json_id,
                first_proj["id"],
                "verification",
                "bad-json-op",
                bad_json_hash,
                bad_json_payload,
                "pending_control_confirmation",
                None,
                None,
                now(),
            ),
        )
    control.confirm_operation(first_proj["id"], bad_json_id, bad_json_hash, 1)

    # 2. Valid JSON but missing required fields (raises KeyError in _apply_recovered_operation).
    bad_keys_id = new_id("operation")
    bad_keys_payload = {"unexpected": "shape"}
    bad_keys_hash = hashlib.sha256(canonical(bad_keys_payload).encode()).hexdigest()
    with store.connect(True) as c:
        c.execute(
            "INSERT INTO business_operations(id,research_id,kind,unique_key,content_hash,payload,status,receipt,result,updated_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                bad_keys_id,
                first_proj["id"],
                "verification",
                "bad-keys-op",
                bad_keys_hash,
                canonical(bad_keys_payload),
                "pending_control_confirmation",
                None,
                None,
                now(),
            ),
        )
    control.confirm_operation(first_proj["id"], bad_keys_id, bad_keys_hash, 1)

    # 3. boss_effects referencing missing decision (raises StoreError != line_version_conflict).
    bad_boss_id = new_id("operation")
    bad_boss_payload = {"decision_task_id": "missing-decision"}
    bad_boss_hash = hashlib.sha256(canonical(bad_boss_payload).encode()).hexdigest()
    with store.connect(True) as c:
        c.execute(
            "INSERT INTO business_operations(id,research_id,kind,unique_key,content_hash,payload,status,receipt,result,updated_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                bad_boss_id,
                first_proj["id"],
                "boss_effects",
                "boss_effects:missing-decision",
                bad_boss_hash,
                canonical(bad_boss_payload),
                "pending_control_confirmation",
                None,
                None,
                now(),
            ),
        )
    control.confirm_operation(first_proj["id"], bad_boss_id, bad_boss_hash, 1)

    # 4. Transient storage_busy operation should remain pending without blocking later ops.
    busy_op_id = new_id("operation")
    busy_payload = {"title": "Busy report", "artifact_id": "art-busy"}
    busy_hash = hashlib.sha256(canonical(busy_payload).encode()).hexdigest()
    with store.connect(True) as c:
        c.execute(
            "INSERT INTO business_operations(id,research_id,kind,unique_key,content_hash,payload,status,receipt,result,updated_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                busy_op_id,
                second_proj["id"],
                "report",
                "report:busy-report",
                busy_hash,
                canonical(busy_payload),
                "pending_control_confirmation",
                None,
                None,
                now(),
            ),
        )
    control.confirm_operation(second_proj["id"], busy_op_id, busy_hash, 1)

    # 5. Healthy verification operation after all the broken ones.
    cycle_id = "good-cycle"
    sub_id = "good-sub"
    store.put("cycle", cycle_id, {"line_id": "line-01", "k": 3, "status": "verifying", "completed_verify_rounds": 0}, second_proj["id"])
    store.put("submission", sub_id, {"cycle_id": cycle_id}, second_proj["id"])
    good_payload = {
        "cycle_id": cycle_id,
        "submission_version_id": sub_id,
        "report": {"passed": True, "checks": ["ok"]},
        "base_round": 0,
        "generation": 1,
    }
    good_hash = hashlib.sha256(canonical(good_payload).encode()).hexdigest()
    with store.connect(True) as c:
        good_op = store._stage(c, second_proj["id"], "verification", f"verify:{cycle_id}:{sub_id}", good_payload)
    control.confirm_operation(second_proj["id"], good_op["id"], good_hash, 1)

    original_apply = store._apply_recovered_operation

    def flaky_apply(c, operation, payload, receipt, allowed, result):
        if operation["id"] == busy_op_id:
            raise StoreError("storage_busy", "busy", 503)
        return original_apply(c, operation, payload, receipt, allowed, result)

    monkeypatch.setattr(store, "_apply_recovered_operation", flaky_apply)

    recovered = store.recover_confirmed_operations(control)

    assert recovered["applied"] == [good_op["id"]]
    assert recovered["pending"] == [busy_op_id]
    assert set(recovered["errors"]) == {bad_json_id, bad_keys_id, bad_boss_id}
    assert store.get("cycle", cycle_id)["completed_verify_rounds"] == 1

    with store.connect() as c:
        statuses = {
            row["id"]: row["status"]
            for row in c.execute("SELECT id, status FROM business_operations").fetchall()
        }
    assert statuses[bad_json_id] == "recovery_failed"
    assert statuses[bad_keys_id] == "recovery_failed"
    assert statuses[bad_boss_id] == "recovery_failed"
    assert statuses[busy_op_id] == "pending_control_confirmation"
    assert statuses[good_op["id"]] == "applied"

    # Subsequent recovery pass after busy clears applies the remaining valid op cleanly.
    monkeypatch.setattr(store, "_apply_recovered_operation", original_apply)
    second_pass = store.recover_confirmed_operations(control)
    assert second_pass == {"applied": [busy_op_id], "pending": [], "conflicts": []}


@pytest.mark.asyncio
@pytest.mark.parametrize("exec_status", ["registered", "running"])
async def test_worker_startup_clears_pidless_interrupted_execution_with_control(tmp_path, exec_status):
    store = Store(tmp_path)
    project = _start_project(store, f"pidless-{exec_status}")
    rid = project["id"]
    control = ControlSupervisor(tmp_path / "control")
    try:
        control.register_project(rid, project["deadline_at"])
        execution_id = f"exec-{exec_status}-attempt-1"
        store.put(
            "execution",
            "exec-key",
            {
                "status": exec_status,
                "mode": "live",
                "execution_attempt_id": execution_id,
                "pid": None,
                "exit_confirmed": False,
            },
            rid,
        )
        control.register_process(rid, execution_id, pid=None, kind="agent")
        stopped = control.terminate(rid)
        store.sync_stop(rid, stopped)
        assert control.status(rid)["state"] == "terminating"
        assert store.project(rid)["status"] == "terminating"

        await reconcile_worker_executions(store, control)
        saved = store.get("execution", "exec-key")
        assert saved["status"] == "interrupted"
        assert saved["exit_confirmed"] is True
        assert saved["exit_reconciled"] is True
        assert control.status(rid)["unfinished"] == []

        await sync_control_stops(store, control)
        assert store.project(rid)["status"] == "terminated"
        assert control.status(rid)["state"] == "terminated"
    finally:
        control.close()


@pytest.mark.asyncio
async def test_sync_control_stops_heals_if_startup_complete_execution_failed(tmp_path):
    store = Store(tmp_path)
    project = _start_project(store, "pidless-retry")
    rid = project["id"]
    control = ControlSupervisor(tmp_path / "control")
    try:
        control.register_project(rid, project["deadline_at"])
        execution_id = "exec-retry-attempt-1"
        store.put(
            "execution",
            "exec-retry",
            {
                "status": "registered",
                "mode": "live",
                "execution_attempt_id": execution_id,
                "pid": None,
                "exit_confirmed": False,
            },
            rid,
        )
        control.register_process(rid, execution_id, pid=None, kind="agent")
        stopped = control.terminate(rid)
        store.sync_stop(rid, stopped)

        failing_control = SimpleNamespace(
            complete_execution=lambda _eid: (_ for _ in ()).throw(ControlUnavailable("transient"))
        )
        await reconcile_worker_executions(store, failing_control)
        saved = store.get("execution", "exec-retry")
        assert saved["status"] == "interrupted"
        assert saved["exit_confirmed"] is True
        assert len(control.status(rid)["unfinished"]) == 1

        # Main loop stop sync clears Control's unfinished entry once reachable.
        await sync_control_stops(store, control)
        assert control.status(rid)["unfinished"] == []
        assert store.project(rid)["status"] == "terminated"
        assert control.status(rid)["state"] == "terminated"
    finally:
        control.close()


def test_control_dispatch_stop_never_completes_unconfirmed_pid_exit(tmp_path, monkeypatch):
    control = ControlSupervisor(tmp_path / "control")
    try:
        control.register_project("research", time.time() + 60)
        control.register_process("research", "live-exec", pid=987654, create_time=12345.0, kind="agent")
        monkeypatch.setattr("backend.runtime.processes.terminate_identity", lambda pid, ct: False)
        control.terminate("research")
        # Give the background stop thread a moment to run.
        time.sleep(0.15)
        state = control.status("research")
        assert [entry["execution_id"] for entry in state["unfinished"]] == ["live-exec"]
        assert state["state"] == "terminating"
    finally:
        control.close()
