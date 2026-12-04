"""Regression tests ensuring Control RPCs never execute under SQLite write locks."""
import asyncio
from contextlib import contextmanager
import threading
from types import SimpleNamespace

import pytest

from backend.adapters.dsh import ResearchStopped
from backend.persistence import Store
from backend.runtime.control import ControlSupervisor
from backend.runtime.watchdog import WatchdogService


def _probe_write_lock_free(write_lock: threading.RLock) -> bool:
    """Return True iff no thread (including the caller) currently holds write_lock."""
    acquired = False

    def probe():
        nonlocal acquired
        acquired = write_lock.acquire(blocking=False)
        if acquired:
            write_lock.release()

    worker = threading.Thread(target=probe)
    worker.start()
    worker.join()
    return acquired


def _instrument_store_and_control(store: Store, control):
    """Wrap store.connect and control RPCs to forbid RPCs inside write locks."""
    local = threading.local()
    rpc_calls = []
    original_connect = store.connect

    @contextmanager
    def tracked_connect(write: bool = False):
        if write:
            local.write_depth = getattr(local, "write_depth", 0) + 1
        try:
            with original_connect(write) as connection:
                yield connection
        finally:
            if write:
                local.write_depth -= 1

    store.connect = tracked_connect

    def wrap_rpc(name):
        original = getattr(control, name)

        def wrapped(*args, **kwargs):
            depth = getattr(local, "write_depth", 0)
            assert depth == 0, f"control.{name} called inside active write transaction (depth={depth})"
            assert _probe_write_lock_free(store._write_lock), f"control.{name} called while Store._write_lock is held"
            rpc_calls.append(name)
            return original(*args, **kwargs)

        setattr(control, name, wrapped)

    wrap_rpc("allows_progress")
    wrap_rpc("status")
    return rpc_calls


@pytest.fixture
def env(tmp_path):
    store = Store(tmp_path)
    project = store.start_project(store.create_project({
        "client_request_id": "p08-lock-test",
        "topic": "Lock contention regression",
        "mode": "demo",
        "team": {"n": 2, "m1": 1, "m2": 1, "boss_members": 1, "k": 3},
        "max_runtime_seconds": 600,
    })["id"])
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(project["id"], project["deadline_at"])
    rpc_calls = _instrument_store_and_control(store, control)
    try:
        yield store, control, project, rpc_calls
    finally:
        control.close()


def test_store_handoff_and_agent_messaging_never_call_control_under_write_lock(env):
    store, control, project, rpc_calls = env
    rid = project["id"]
    store.put("cycle", "cycle-1", {"line_id": "line-01", "k": 3, "status": "verifying", "completed_verify_rounds": 0}, rid)
    store.update_line(rid, "line-01", cycle_id="cycle-1")
    store.put("submission", "sub-1", {
        "cycle_id": "cycle-1", "spec_id": "spec-1", "code_version": "code-1", "run_ids": ["run-1"],
    }, rid)
    report = {"passed": False, "checks": ["ok"], "spec_id": "spec-1", "code_version": "code-1", "run_ids": ["run-1"]}
    oid = store.commit_verification("cycle-1", "sub-1", report, 1, control)["operation_id"]

    rpc_calls.clear()
    assert store.dispatch_outbox(control)["delivered"] == [oid]
    assert "allows_progress" in rpc_calls

    rpc_calls.clear()
    consumed = store.consume_inbox(rid, "line-01/exploration", "rev-1", "cycle-1", control)
    assert len(consumed) == 1
    assert "allows_progress" in rpc_calls

    context = {
        "research_id": rid, "agent_id": "line-01/exploration/member-01", "role": "exploration",
        "line_id": "line-01", "direction_epoch": 1, "control_generation": 1,
        "execution_id": "exec-1", "task_id": "task-1", "conversation_id": "conv-1",
    }
    rpc_calls.clear()
    delivered = store.deliver_agent_message(context, ["line-01/critic"], "Need check", "call-1", control)
    assert delivered["delivery_status"] == "delivered"
    assert "allows_progress" in rpc_calls

    rpc_calls.clear()
    inbox_items = store.consume_agent_inbox(rid, "line-01/critic/member-01", "turn-1", control, 1)
    assert len(inbox_items) == 1
    assert "allows_progress" in rpc_calls

    # Also verify dispatch_outbox stop/cancel path calls control.status outside write lock.
    store.put("submission", "sub-2", {
        "cycle_id": "cycle-1", "spec_id": "spec-1", "code_version": "code-1", "run_ids": ["run-1"],
    }, rid)
    oid2 = store.commit_verification("cycle-1", "sub-2", {**report, "passed": True}, 1, control)["operation_id"]
    control.terminate(rid)
    rpc_calls.clear()
    assert store.dispatch_outbox(control)["cancelled"] == [oid2]
    assert "allows_progress" in rpc_calls and "status" in rpc_calls


@pytest.mark.asyncio
async def test_watchdog_apply_and_scope_closure_never_call_control_under_write_lock(env):
    store, control, project, rpc_calls = env
    rid = project["id"]
    store.put("cycle", "cycle-1", {"line_id": "line-01", "k": 3, "status": "verifying", "completed_verify_rounds": 0}, rid)
    store.update_line(rid, "line-01", cycle_id="cycle-1")

    # 1. WatchdogService.apply across task, line, run, and outbox repairs
    task = store.add_task(rid, "line", {"line_id": "line-01", "direction_epoch": 1, "cycle_id": "cycle-1"}, "lost-task")
    store.patch("task", task["id"], status="failed")
    event = store.put("watchdog_event", "event-1", {
        "line_id": "line-01", "direction_epoch": 1, "cycle_id": "cycle-1",
        "control_generation": 1, "status": "diagnosing", "lease_token": "lease-1",
    }, rid)

    run_doc = {"research_id": rid, "line_id": "line-01", "experiment_run_id": "run-1", "state": "unknown"}
    store.put("run", "run-1", run_doc, rid)
    store.put("submission", "sub-wd", {
        "cycle_id": "cycle-1", "spec_id": "spec-1", "code_version": "code-1", "run_ids": ["run-1"],
    }, rid)
    outbox_id = store.commit_verification("cycle-1", "sub-wd", {
        "passed": True, "checks": ["ok"], "spec_id": "spec-1", "code_version": "code-1", "run_ids": ["run-1"],
    }, 1, control)["operation_id"]

    runner = SimpleNamespace(
        status=lambda run_id=None: {**run_doc, "state": "completed"} if run_id == "run-1" else {"runs": []},
        resources=lambda: {"allocations": []},
    )
    adapter = SimpleNamespace(execute_turn=None)
    engine = SimpleNamespace(store=store, control=control, runner=runner, demo=adapter, live=adapter)
    service = WatchdogService(engine)

    rpc_calls.clear()
    service.apply("event-1", {"action": "inject_prompt", "target_id": task["id"], "content_markdown": "Fix spec"}, "lease-1")
    service.apply("event-1", {"action": "reconcile_run", "target_id": "run-1"}, "lease-1")
    service.apply("event-1", {"action": "redeliver_handoff", "target_id": outbox_id}, "lease-1")
    assert "allows_progress" in rpc_calls

    # Line restoration path
    store.update_line(rid, "line-02", cycle_id="cycle-2")
    store.put("watchdog_event", "event-2", {
        "line_id": "line-02", "direction_epoch": 1, "cycle_id": "cycle-2",
        "control_generation": 1, "status": "diagnosing", "lease_token": "lease-2",
    }, rid)
    rpc_calls.clear()
    service.apply("event-2", {"action": "restore_line_task", "target_id": f"{rid}:line-02"}, "lease-2")
    assert "allows_progress" in rpc_calls

    # 2. _commit_diagnostic + _close_scope when line completes concurrently
    store.update_line(rid, "line-01", phase="completed", finish_requested=True)
    rpc_calls.clear()
    assert service._commit_diagnostic(event, status="awaiting_progress") is None
    assert store.get("watchdog_event", "event-1")["status"] == "scope_closed"
    assert "allows_progress" in rpc_calls and "status" in rpc_calls

    # 3. poll() closing a diagnosing task that raised ResearchStopped
    async def abort_diagnosis():
        control.terminate(rid)
        raise ResearchStopped("stopped during diagnosis")

    task_handle = asyncio.create_task(abort_diagnosis())
    task_handle.watchdog_lease_token = "lease-2"
    service.active["event-2"] = task_handle
    await asyncio.wait({task_handle})
    rpc_calls.clear()
    await service.poll()
    assert store.get("watchdog_event", "event-2")["status"] == "cancelled"
    assert "allows_progress" in rpc_calls and "status" in rpc_calls

    # 4. diagnose() early closure when project is no longer allowed
    store.put("watchdog_event", "event-3", {
        "line_id": "line-02", "direction_epoch": 1, "cycle_id": "cycle-2",
        "control_generation": 1, "status": "diagnosing", "lease_token": "lease-3",
    }, rid)
    store.update_project(rid, status="completed")
    rpc_calls.clear()
    await service.diagnose(store.get("watchdog_event", "event-3"))
    assert store.get("watchdog_event", "event-3")["status"] == "cancelled"
    assert "allows_progress" in rpc_calls and "status" in rpc_calls
    await service.close()
