"""Project completion requires a published report, even without finish_project."""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from backend.persistence.store import Store
from backend.runtime.control import ControlSupervisor


@pytest.fixture
def completed_lines(tmp_path):
    store = Store(tmp_path)
    project = store.start_project(store.create_project({
        "topic": "Natural completion", "client_request_id": "natural-completion",
        "mode": "demo", "team": {"n": 2},
    })["id"])
    rid = project["id"]
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(rid, project["deadline_at"], project["control_generation"])
    for line in store.lines(rid):
        store.update_line(rid, line["line_id"], phase="completed", finish_requested=True)
    for task in store.list("task", rid):
        store.finish_task(task["id"])
    try:
        yield store, rid, control
    finally:
        control.close()


def paper_tasks(store, rid):
    return [task for task in store.list("task", rid) if task["kind"] == "paper"]


@pytest.mark.parametrize("status", ["pending", "running", "waiting_recovery", "retry_wait"])
def test_active_research_task_prevents_report_dispatch(completed_lines, status):
    store, rid, control = completed_lines
    task = store.add_task(rid, "boss", {}, "last-boss")
    store.patch("task", task["id"], status=status)
    assert store.advance_project_completion(rid, control)["status"] == "not_ready"
    assert store.project(rid)["status"] == "running"
    assert not paper_tasks(store, rid)


def test_unfinished_line_prevents_report_dispatch(completed_lines):
    store, rid, control = completed_lines
    store.update_line(rid, "line-02", phase="waiting_boss", finish_requested=False)
    assert store.advance_project_completion(rid, control)["status"] == "not_ready"
    assert not paper_tasks(store, rid)


def test_concurrent_completion_creates_only_one_pending_paper(completed_lines, monkeypatch):
    store, rid, control = completed_lines
    other_store = Store(store.data_dir)
    confirm = control.confirm_operation
    barrier = Barrier(2)

    def confirm_together(*args, **kwargs):
        receipt = confirm(*args, **kwargs)
        barrier.wait(timeout=10)
        return receipt

    monkeypatch.setattr(control, "confirm_operation", confirm_together)
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda current: current.advance_project_completion(rid, control),
            (store, other_store)))
    # The real control journal may still be persisting the shared receipt when
    # the second caller reads it; it must defer rather than admit duplicate work.
    assert any(result["status"] == "report_pending" for result in results)
    assert all(result["status"] in {"report_pending", "awaiting_confirmation_sync", "not_ready"}
        for result in results)
    papers = paper_tasks(store, rid)
    assert len(papers) == 1
    assert papers[0]["status"] == "pending"
    assert len(store.list("report_snapshot", rid)) == 1
    assert store.project(rid)["status"] == "running"
    monkeypatch.setattr(control, "confirm_operation", confirm)
    for _ in range(2):
        store.advance_project_completion(rid, control)
    assert [task["id"] for task in paper_tasks(store, rid)] == [papers[0]["id"]]


def test_existing_successful_report_allows_completion_without_new_paper(completed_lines):
    store, rid, control = completed_lines
    path = store.data_dir / "report.md"
    path.write_text("# Published result\n", encoding="utf-8")
    artifact = store.register_artifact(rid, path, "text/markdown")
    store.add_task(rid, "paper", {"snapshot_id": "earlier-snapshot"}, "earlier-paper")
    store.finish_task("earlier-paper")
    store.commit_report(rid, "earlier-paper", {"status": "completed",
        "title": "Published result", "content_markdown": "Actual result",
        "artifact_id": artifact["id"], "snapshot_id": "earlier-snapshot"}, control)
    assert store.advance_project_completion(rid, control)["status"] == "completed"
    assert store.project(rid)["status"] == "completed"
    assert [task["id"] for task in paper_tasks(store, rid)] == ["earlier-paper"]


@pytest.mark.parametrize("status", ["failed", "cancelled", "completed"])
def test_terminal_paper_without_published_report_blocks_false_completion(completed_lines, status):
    store, rid, control = completed_lines
    store.add_task(rid, "paper", {"snapshot_id": "missing-result"}, "prior-paper")
    store.patch("task", "prior-paper", status=status)
    assert store.advance_project_completion(rid, control)["status"] == "blocked"
    assert store.project(rid)["status"] == "blocked"
    assert store.project(rid)["blocked_reason"] == "report_missing"
    assert [task["id"] for task in paper_tasks(store, rid)] == ["prior-paper"]
    assert not store.list("report", rid)
    store.advance_project_completion(rid, control)
    assert len(paper_tasks(store, rid)) == 1


@pytest.mark.parametrize("state", ["pausing", "paused", "terminating", "terminated", "completed"])
def test_nonrunning_project_cannot_dispatch_paper(completed_lines, state):
    store, rid, control = completed_lines
    store.update_project(rid, status=state)
    store.advance_project_completion(rid, control)
    assert store.project(rid)["status"] == state
    assert not paper_tasks(store, rid)
    assert not store.list("report_snapshot", rid)


def test_expired_project_cannot_dispatch_paper(completed_lines):
    store, rid, control = completed_lines
    store.update_project(rid, deadline_at="2000-01-01T00:00:00Z")
    store.advance_project_completion(rid, control)
    assert store.project(rid)["status"] != "completed"
    assert not paper_tasks(store, rid)


@pytest.mark.parametrize("change", ["stop", "pause", "generation", "deadline"])
def test_control_or_project_change_after_confirmation_prevents_dispatch(completed_lines, monkeypatch, change):
    store, rid, control = completed_lines
    confirm = control.confirm_operation

    def confirm_then_change(*args, **kwargs):
        receipt = confirm(*args, **kwargs)
        if change == "stop":
            control.terminate(rid)
        elif change == "pause":
            store.update_project(rid, status="paused")
        elif change == "generation":
            store.update_project(rid, control_generation=2)
        else:
            store.update_project(rid, deadline_at="2000-01-01T00:00:00Z")
        return receipt

    monkeypatch.setattr(control, "confirm_operation", confirm_then_change)
    store.advance_project_completion(rid, control)
    assert not any(task["status"] == "pending" for task in paper_tasks(store, rid))
    assert store.project(rid)["status"] != "completed"


def test_report_creation_rolls_back_and_recovers_confirmed_operation(completed_lines, monkeypatch):
    store, rid, control = completed_lines
    put = store._put

    def fail_task_write(connection, kind, identity, data, research_id=None):
        if kind == "task" and data.get("kind") == "paper":
            raise OSError("Paper task write failed")
        return put(connection, kind, identity, data, research_id)

    monkeypatch.setattr(store, "_put", fail_task_write)
    with pytest.raises(OSError, match="Paper task write failed"):
        store.advance_project_completion(rid, control)
    assert not store.list("report_snapshot", rid)
    assert not paper_tasks(store, rid)
    assert store.project(rid)["status"] == "running"
    monkeypatch.setattr(store, "_put", put)
    assert store.recover_confirmed_operations(control)["applied"]
    assert len(paper_tasks(store, rid)) == 1
    assert paper_tasks(store, rid)[0]["status"] == "pending"
    assert len(store.list("report_snapshot", rid)) == 1
    assert store.recover_confirmed_operations(control)["applied"] == []


def test_failed_paper_retry_reopens_report_block_without_duplicate_task(completed_lines):
    store, rid, control = completed_lines
    store.add_task(rid, "paper", {"snapshot_id": "prior-snapshot"}, "retryable-paper")
    store.finish_task("retryable-paper", error={"code": "model_execution_failed", "message": "Temporary failure"})
    assert store.advance_project_completion(rid, control)["status"] == "blocked"
    store.retry_failed_tasks(rid)
    project = store.reconcile_project_liveness(rid)
    assert project["status"] == "running"
    assert project.get("blocked_reason") is None
    papers = paper_tasks(store, rid)
    assert len(papers) == 1
    assert papers[0]["id"] == "retryable-paper"
    assert papers[0]["status"] == "pending"


@pytest.mark.parametrize("status", ["cancelled", "completed"])
def test_explicit_retry_replaces_terminal_paper_without_report(completed_lines, status):
    store, rid, control = completed_lines
    original = store.add_task(rid, "paper", {"snapshot_id": "frozen-evidence"}, "terminal-paper")
    store.patch("task", original["id"], status=status)
    assert store.advance_project_completion(rid, control)["status"] == "blocked"
    store.retry_failed_tasks(rid)
    pending = [task for task in paper_tasks(store, rid) if task["status"] == "pending"]
    assert len(pending) == 1
    assert pending[0]["id"] != original["id"]
    assert pending[0]["payload"] == original["payload"]
    assert store.get("task", original["id"])["status"] == status
    store.retry_failed_tasks(rid)
    assert len(paper_tasks(store, rid)) == 2
    assert store.reconcile_project_liveness(rid)["status"] == "running"


def test_stop_winning_completion_race_cannot_mark_project_completed(completed_lines, monkeypatch):
    store, rid, control = completed_lines
    store.put("report", "published", {"status": "completed"}, rid)
    allows = control.allows_progress

    def allowed_then_stopped(*args, **kwargs):
        allowed = allows(*args, **kwargs)
        control.terminate(rid)
        return allowed

    monkeypatch.setattr(control, "allows_progress", allowed_then_stopped)
    store.advance_project_completion(rid, control)
    assert store.project(rid)["status"] != "completed"


def test_recovered_published_report_reopens_completion_gate(completed_lines):
    store, rid, control = completed_lines
    store.add_task(rid, "paper", {"snapshot_id": "frozen"}, "finished-paper")
    store.finish_task("finished-paper")
    assert store.advance_project_completion(rid, control)["status"] == "blocked"
    store.commit_report(rid, "finished-paper", {"status": "completed",
        "title": "Recovered report", "content_markdown": "Restored confirmed result"}, control)
    assert store.reconcile_project_liveness(rid)["status"] == "running"
    assert store.advance_project_completion(rid, control)["status"] == "completed"
    assert len(paper_tasks(store, rid)) == 1


def test_control_completion_replays_after_business_write_failure(completed_lines, monkeypatch):
    store, rid, control = completed_lines
    store.put("report", "published", {"status": "completed"}, rid)
    update = store._update_project

    def fail_completion(connection, identity, **changes):
        if changes.get("status") == "completed":
            raise OSError("completion write failed")
        return update(connection, identity, **changes)

    monkeypatch.setattr(store, "_update_project", fail_completion)
    with pytest.raises(OSError, match="completion write failed"):
        store.advance_project_completion(rid, control)
    assert control.status(rid).get("completion_persisted")
    assert store.project(rid)["status"] == "running"
    monkeypatch.setattr(store, "_update_project", update)
    assert store.advance_project_completion(rid, control)["status"] == "completed"
    assert store.project(rid)["status"] == "completed"


def test_control_completion_is_durable_and_late_stop_cannot_reverse_it(completed_lines):
    store, rid, control = completed_lines
    store.put("report", "published", {"status": "completed"}, rid)
    assert store.advance_project_completion(rid, control)["status"] == "completed"
    assert not control.terminate(rid)["stopped"]
    recovered = ControlSupervisor(store.data_dir / "control")
    try:
        status = recovered.status(rid)
        assert status["completed"] and status["completion_persisted"]
        assert not status["stopped"]
    finally:
        recovered.close()


def test_control_journal_failure_defers_business_completion_until_retry(completed_lines, monkeypatch):
    store, rid, control = completed_lines
    store.put("report", "published", {"status": "completed"}, rid)
    append = control.journal.append

    def fail_completion(record):
        if record["kind"] == "complete":
            raise OSError("completion journal unavailable")
        return append(record)

    monkeypatch.setattr(control.journal, "append", fail_completion)
    assert store.advance_project_completion(rid, control)["status"] == "awaiting_confirmation_sync"
    assert store.project(rid)["status"] == "running"
    assert not control.status(rid)["completion_persisted"]
    monkeypatch.setattr(control.journal, "append", append)
    assert store.advance_project_completion(rid, control)["status"] == "completed"
