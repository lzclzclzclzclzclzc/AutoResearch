"""Worker restart admission requires complete exit evidence, not a missing root."""
from types import SimpleNamespace

import psutil
import pytest

from backend.adapters import runtime_job
from backend.persistence.store import Store
from backend.runtime.worker import reconcile_worker_executions
from backend.runtime import worker


MISSING_PID = 2147483647
JOB_NAME = "Local\\AutoResearchSDK-78c31a25-949a-4bb1-8c6e-a6cbbf47a9b8"


@pytest.fixture
def execution_scene(tmp_path, monkeypatch):
    store = Store(tmp_path)
    project = store.create_project({
        "topic": "Local worker exit reconciliation fixture",
        "client_request_id": "worker-exit-fixture", "mode": "demo",
    })
    original_process, original_pid_exists = psutil.Process, psutil.pid_exists

    def missing_process(pid=None):
        if pid == MISSING_PID:
            raise psutil.NoSuchProcess(pid)
        return original_process(pid)

    monkeypatch.setattr(psutil, "Process", missing_process)
    monkeypatch.setattr(psutil, "pid_exists",
        lambda pid: False if pid == MISSING_PID else original_pid_exists(pid))

    def record(**overrides):
        return store.put("execution", "old-attempt", {
            "execution_attempt_id": "old-attempt", "status": "running",
            "mode": "native_sdk", "pid": MISSING_PID, "pid_create_time": 12345.0,
            "exit_confirmed": False, "process_tree_complete": False,
            **overrides,
        }, project["id"])

    return store, record


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["registered", "running", "unknown"])
@pytest.mark.parametrize("complete_tree", [False, True])
async def test_dead_owner_with_unproven_job_stays_unknown(
    execution_scene, monkeypatch, status, complete_tree,
):
    store, record = execution_scene
    record(status=status, process_tree_complete=complete_tree,
        process_tree=[{"pid": MISSING_PID, "pid_create_time": 12345.0}],
        runtime_containment={"kind": "windows_job", "name": JOB_NAME})
    monkeypatch.setattr(runtime_job, "runtime_job_exited", lambda _: False)

    await reconcile_worker_executions(store)

    saved = store.get("execution", "old-attempt")
    assert saved["status"] == "unknown"
    assert saved["exit_confirmed"] is False


@pytest.mark.asyncio
async def test_legacy_dead_owner_without_complete_receipt_stays_unknown(execution_scene):
    store, record = execution_scene
    record()

    await reconcile_worker_executions(store)

    saved = store.get("execution", "old-attempt")
    assert saved["status"] == "unknown"
    assert saved["exit_confirmed"] is False


@pytest.mark.asyncio
async def test_dead_owner_and_proven_job_exit_record_durable_confirmation(execution_scene, monkeypatch):
    store, record = execution_scene
    record(runtime_containment={"kind": "windows_job", "name": JOB_NAME})
    monkeypatch.setattr(runtime_job, "runtime_job_exited", lambda _: True)

    await reconcile_worker_executions(store)

    saved = store.get("execution", "old-attempt")
    assert saved["status"] == "interrupted"
    assert saved["exit_confirmed"] is True


@pytest.mark.asyncio
async def test_complete_legacy_tree_receipt_records_durable_confirmation(execution_scene):
    store, record = execution_scene
    record(process_tree_complete=True,
        process_tree=[{"pid": MISSING_PID, "pid_create_time": 12345.0}])

    await reconcile_worker_executions(store)

    saved = store.get("execution", "old-attempt")
    assert saved["status"] == "interrupted"
    assert saved["exit_confirmed"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize("job_contained", [False, True])
async def test_owner_cleanup_keeps_job_and_previous_descendant_evidence(
    execution_scene, monkeypatch, job_contained,
):
    store, record = execution_scene
    orphan_pid, owner_alive = MISSING_PID - 1, True
    original_process = psutil.Process

    def process(pid=None):
        if pid == MISSING_PID:
            if owner_alive:
                return SimpleNamespace(create_time=lambda: 12345.0)
            raise psutil.NoSuchProcess(pid)
        if pid == orphan_pid:
            return SimpleNamespace(create_time=lambda: 23456.0)
        return original_process(pid)

    def cleanup(pid, *, receipt=None):
        nonlocal owner_alive
        owner_alive = False
        if receipt is not None:
            receipt.update(process_tree_complete=True,
                process_tree=[{"pid": MISSING_PID, "pid_create_time": 12345.0}])
        return True

    monkeypatch.setattr(psutil, "Process", process)
    monkeypatch.setattr(psutil, "pid_exists", lambda _: True)
    monkeypatch.setattr(worker, "kill_tree", cleanup)
    if job_contained:
        record(runtime_containment={"kind": "windows_job", "name": JOB_NAME})
        monkeypatch.setattr(runtime_job, "runtime_job_exited", lambda _: False)
    else:
        record(process_tree_complete=True,
            process_tree=[{"pid": orphan_pid, "pid_create_time": 23456.0}])

    await reconcile_worker_executions(store)

    saved = store.get("execution", "old-attempt")
    assert saved["status"] == "unknown"
    assert saved["exit_confirmed"] is False
    if not job_contained:
        assert {"pid": orphan_pid, "pid_create_time": 23456.0} in saved["process_tree"]
