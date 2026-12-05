"""Regression tests for terminal state integrity and Control non-transactional state isolation."""
from __future__ import annotations

import concurrent.futures
import threading
import time
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from apps.api.main import create_app
from backend.persistence import Store, StoreError
from backend.runtime.control import ControlSupervisor, ControlUnavailable, DurableJournal
from backend.services.credentials import CredentialService


def _started_project(store: Store, client_request_id: str = "proj-1", **extra) -> dict:
    project = store.create_project({
        "title": "Terminal integrity test",
        "topic": "State integrity",
        "mode": "demo",
        "client_request_id": client_request_id,
        **extra,
    })
    return store.start_project(project["id"])


def test_sync_stop_refuses_to_overwrite_completed_or_quarantined_or_terminated_project(tmp_path):
    store = Store(tmp_path)
    completed = _started_project(store, "completed-proj")
    rid_completed = completed["id"]
    task = store.add_task(rid_completed, "paper", {}, "paper-1")
    store.finish_task(task["id"])
    store.update_project(rid_completed, status="completed", completed_at="2026-12-05T00:00:00Z")
    before_completed = store.project(rid_completed)

    assert store.sync_stop(rid_completed, {
        "stop_id": "late-stop-1",
        "reason": "user_requested",
        "stopped": True,
        "execution_stopped": True,
        "unfinished": [],
    }) is False
    assert store.project(rid_completed) == before_completed
    assert not [e for e in store.events(rid_completed) if e["type"] in {"research.terminating", "research.terminated"}]
    with store.connect() as c:
        assert c.execute("SELECT 1 FROM stop_sync WHERE research_id=?", (rid_completed,)).fetchone() is None

    quarantined = _started_project(store, "quarantined-proj")
    rid_q = quarantined["id"]
    store.update_project(rid_q, status="quarantined")
    before_q = store.project(rid_q)
    assert store.sync_stop(rid_q, {"stop_id": "stop-q", "stopped": True, "execution_stopped": True, "unfinished": []}) is False
    assert store.project(rid_q) == before_q

    terminated = _started_project(store, "terminated-proj")
    rid_t = terminated["id"]
    assert store.sync_stop(rid_t, {"stop_id": "stop-t-1", "stopped": True, "execution_stopped": True, "unfinished": []}) is True
    assert store.project(rid_t)["status"] == "terminated"
    before_t = store.project(rid_t)
    # A new stop_id must not downgrade an already terminated project back to terminating.
    assert store.sync_stop(rid_t, {"stop_id": "stop-t-2", "stopped": True, "execution_stopped": False, "unfinished": ["exec-1"]}) is False
    assert store.project(rid_t) == before_t


@pytest.mark.parametrize("terminal_status", ["completed", "terminated", "terminating", "quarantined"])
@pytest.mark.parametrize("kind", ["pause", "resume", "retry", "recover", "rebind_credential"])
def test_commands_endpoint_blocks_all_terminal_states(tmp_path, terminal_status, kind):
    app = create_app(tmp_path, control_client=SimpleNamespace(allows_progress=lambda *_: True), testing=True)
    with TestClient(app) as client:
        client.headers["X-CSRF-Token"] = client.get("/api/session").json()["csrf_token"]
        created = client.post("/api/research", json={
            "title": "Terminal command block",
            "topic": "Block commands",
            "mode": "demo",
            "client_request_id": f"proj-{terminal_status}-{kind}",
        })
        assert created.status_code == 201
        rid = created.json()["id"]
        app.state.store.start_project(rid)
        app.state.store.update_project(rid, status=terminal_status)
        before = app.state.store.project(rid)

        resp = client.post(f"/api/research/{rid}/commands", json={
            "kind": kind,
            "client_request_id": f"cmd-{terminal_status}-{kind}",
        })
        assert resp.status_code == 409, resp.text
        assert resp.json()["code"] == "research_stopped"
        assert app.state.store.project(rid) == before
    app.state.control_executor.shutdown(wait=True)


def test_commands_endpoint_rechecks_terminal_state_in_phase2_commit(tmp_path):
    store = Store(tmp_path)
    p = _started_project(store, "race-proj")
    rid = p["id"]

    class RacingControl:
        def allows_progress(self, research_id, generation=None):
            # Project completes after Phase 1 read before Phase 2 write transaction.
            if store.project(research_id)["status"] == "running":
                store.update_project(research_id, status="completed")
            return True

    app = create_app(tmp_path, control_client=RacingControl(), testing=True)
    app.state.store = store
    with TestClient(app) as client:
        client.headers["X-CSRF-Token"] = client.get("/api/session").json()["csrf_token"]
        resp = client.post(f"/api/research/{rid}/commands", json={
            "kind": "pause",
            "client_request_id": "cmd-race-pause",
        })
        assert resp.status_code == 409
        assert resp.json()["code"] == "research_stopped"
        assert store.project(rid)["status"] == "completed"
    app.state.control_executor.shutdown(wait=True)


def _setup_credential_file(service: CredentialService, provider_id: str, ref: str = "credential-0123456789abcdef0123456789abcdef"):
    dpapi_path = service.root / f"{ref}.dpapi"
    dpapi_path.write_bytes(b"protected-secret")
    provider = service.store.get("provider", provider_id)
    service.store.patch(
        "provider",
        provider_id,
        credential_ref=ref,
        configured=True,
        credential_mask="••••1234",
        credential_disabled=False,
        credential_version=provider.get("credential_version", 0) + 1,
    )
    return dpapi_path


def test_credential_delete_skips_quarantined_and_all_terminal_projects(tmp_path):
    store = Store(tmp_path)
    service = CredentialService(tmp_path, store)
    dpapi_path = _setup_credential_file(service, "deepseek-default")

    active = _started_project(store, "active-proj")
    terminal_projects = {}
    for status in ("completed", "terminated", "terminating", "quarantined"):
        proj = _started_project(store, f"proj-{status}")
        store.update_project(proj["id"], status=status)
        terminal_projects[status] = store.project(proj["id"])

    result = service.delete("deepseek-default")
    assert result["credential_disabled"] is True
    assert result["configured"] is False
    assert not dpapi_path.exists()

    assert store.project(active["id"])["status"] == "blocked"
    assert store.project(active["id"])["blocked_reason"] == "credential_missing"
    assert any(e["type"] == "research.blocked" for e in store.events(active["id"]))

    for status, before in terminal_projects.items():
        assert store.project(before["id"]) == before
        assert not any(e["type"] == "research.blocked" for e in store.events(before["id"]))


def test_credential_delete_is_atomic_and_preserves_dpapi_on_db_failure(tmp_path, monkeypatch):
    store = Store(tmp_path)
    service = CredentialService(tmp_path, store)
    dpapi_path = _setup_credential_file(service, "deepseek-default")
    provider_before = store.get("provider", "deepseek-default")

    p1 = _started_project(store, "atomic-1")
    p2 = _started_project(store, "atomic-2")

    orig_update = store._update_project
    calls = []

    def fail_on_second_project(c, research_id, **changes):
        calls.append(research_id)
        if len(calls) == 2:
            raise OSError("Injected DB write failure")
        return orig_update(c, research_id, **changes)

    monkeypatch.setattr(store, "_update_project", fail_on_second_project)
    with pytest.raises(OSError, match="Injected DB write failure"):
        service.delete("deepseek-default")

    # Transaction rolled back completely and .dpapi file was NOT deleted.
    assert dpapi_path.is_file()
    assert store.get("provider", "deepseek-default") == provider_before
    assert store.project(p1["id"])["status"] == "running"
    assert store.project(p2["id"])["status"] == "running"
    assert not any(e["type"] == "research.blocked" for e in store.events(p1["id"]))
    assert not any(e["type"] == "research.blocked" for e in store.events(p2["id"]))


@pytest.mark.parametrize("failure_mode", ["sync_append", "async_write"])
def test_complete_project_journal_failure_rolls_back_and_allows_terminate_and_retry(tmp_path, monkeypatch, failure_mode):
    control = ControlSupervisor(tmp_path)
    try:
        rid = "proj-complete-fail"
        control.register_project(rid, time.time() + 60)

        if failure_mode == "sync_append":
            def fail_append(record):
                if record.get("kind") == "complete":
                    raise OSError("append unavailable")
                return DurableJournal.append(control.journal, record)

            monkeypatch.setattr(control.journal, "append", fail_append)
        else:
            orig_write = control.journal._write

            def fail_write(record):
                if record.get("kind") == "complete":
                    raise OSError("disk full")
                return orig_write(record)

            monkeypatch.setattr(control.journal, "_write", fail_write)

        with pytest.raises(ControlUnavailable):
            control.complete_project(rid)

        status = control.status(rid)
        assert status["state"] == "running"
        assert status["allowed"] is True
        assert not status.get("completed")
        assert not status.get("completion_persisted")

        # Subsequent terminate must succeed and stop the project cleanly.
        stopped = control.terminate(rid, reason="user_requested")
        assert stopped["stopped"] is True
        assert not control.allows_progress(rid)
    finally:
        control.close()


def test_complete_project_journal_failure_allows_retry_and_close_stops_unpersisted(tmp_path, monkeypatch):
    control = ControlSupervisor(tmp_path)
    orig_write = control.journal._write
    should_fail = True

    def flaky_write(record):
        if should_fail and record.get("kind") == "complete":
            raise OSError("transient failure")
        return orig_write(record)

    monkeypatch.setattr(control.journal, "_write", flaky_write)
    control.register_project("retryable", time.time() + 60)
    control.register_project("shutdown-target", time.time() + 60)

    with pytest.raises(ControlUnavailable):
        control.complete_project("retryable")
    with pytest.raises(ControlUnavailable):
        control.complete_project("shutdown-target")

    # Retry succeeds once journal recovers.
    should_fail = False
    completed = control.complete_project("retryable")
    assert completed["state"] == "completed"
    assert completed["completion_persisted"] is True

    # close() must still terminate shutdown-target (whose completion was never persisted),
    # while leaving durably completed "retryable" unstopped.
    control.close()
    assert control.status("retryable")["state"] == "completed"
    assert control.status("retryable")["stopped"] is False
    assert control.status("shutdown-target")["stopped"] is True
    assert control.status("shutdown-target")["reason"] == "control_shutdown"


def test_terminate_wins_race_during_in_flight_complete_project(tmp_path):
    class BlockingCompleteJournal(DurableJournal):
        entered = threading.Event()
        release = threading.Event()

        def _write(self, record):
            if record.get("kind") == "complete":
                self.entered.set()
                self.release.wait(3)
            return super()._write(record)

    journal = BlockingCompleteJournal(tmp_path)
    control = ControlSupervisor(journal=journal)
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    try:
        rid = "race-complete-stop"
        control.register_project(rid, time.time() + 60)
        future = pool.submit(control.complete_project, rid)
        assert journal.entered.wait(2)

        # Terminate arrives while complete_project is blocked on journal I/O.
        stopped = control.terminate(rid, reason="user_requested")
        assert stopped["stopped"] is True
        assert not control.allows_progress(rid)

        journal.release.set()
        result = future.result(timeout=2)
        assert result["stopped"] is True
        assert result["state"] != "completed"
    finally:
        journal.release.set()
        pool.shutdown()
        control.close()

    # Restarting from journal must also keep the project stopped, not completed.
    restarted = ControlSupervisor(tmp_path)
    try:
        assert restarted.status(rid)["stopped"] is True
        assert restarted.status(rid)["state"] != "completed"
        assert not restarted.allows_progress(rid)
    finally:
        restarted.close()


@pytest.mark.parametrize("failure_mode", ["sync_append", "async_write"])
def test_confirm_operation_journal_failure_allows_retry_to_succeed(tmp_path, monkeypatch, failure_mode):
    control = ControlSupervisor(tmp_path)
    try:
        rid = "proj-confirm-retry"
        control.register_project(rid, time.time() + 60)

        if failure_mode == "sync_append":
            orig_append = control.journal.append

            def fail_once(record):
                if record.get("kind") == "confirmation":
                    raise OSError("append failed")
                return orig_append(record)

            monkeypatch.setattr(control.journal, "append", fail_once)
        else:
            orig_write = control.journal._write

            def fail_once_write(record):
                if record.get("kind") == "confirmation":
                    raise OSError("disk full")
                return orig_write(record)

            monkeypatch.setattr(control.journal, "_write", fail_once_write)

        with pytest.raises(ControlUnavailable):
            control.confirm_operation(rid, "op-1", "hash-1")
        assert control.get_confirmation("op-1") is None

        # Restore journal and retry the exact same operation_id + content_hash.
        monkeypatch.undo()
        receipt = control.confirm_operation(rid, "op-1", "hash-1")
        assert receipt["persisted"] is True
        assert receipt["operation_id"] == "op-1"
        assert receipt["content_hash"] == "hash-1"
        assert control.get_confirmation("op-1") == receipt
    finally:
        control.close()
