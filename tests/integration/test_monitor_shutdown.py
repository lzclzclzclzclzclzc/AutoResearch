"""Monitor cleanup keeps experiment outcomes separate from model cancellation."""
import asyncio
import sys
from types import SimpleNamespace

import pytest
from pydantic import BaseModel

from backend.adapters.dsh import DshRuntimeAdapter, RuntimeBlocked, kill_tree
from backend.graphs.engine import ResearchEngine
from backend.persistence.store import Store
from backend.runtime.control import ControlSupervisor
from packages.contracts.research import ExperimentSpec


class Reply(BaseModel):
    content_markdown: str


@pytest.mark.asyncio
@pytest.mark.parametrize("reason, expected_code", [
    ("monitor_run_finished", "monitor_run_finished"),
    (None, "CancelledError"),
])
async def test_monitor_cancellation_records_its_reason_and_confirms_child_exit(tmp_path, monkeypatch, reason, expected_code):
    store = Store(tmp_path)
    project = store.start_project(store.create_project({
        "topic": "Local monitor cleanup", "mode": "live", "client_request_id": "monitor-cleanup",
    })["id"])
    rid = project["id"]
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(rid, project["deadline_at"])
    store.put("run", "run", {"state": "completed", "exit_code": 0}, rid)
    adapter = DshRuntimeAdapter(store, control,
        SimpleNamespace(get_secret=lambda *args, **kwargs: "local-fixture-key"), runner=object())
    ready = asyncio.Event()
    def register(**kwargs):
        ready.set()
        return "local-fixture-capability"
    adapter.gateway = SimpleNamespace(url="http://127.0.0.1:1", register=register,
        revoke=lambda *args, **kwargs: None, last_message=lambda *_: None, close=lambda: None)
    monkeypatch.setattr(adapter, "availability", lambda: {"available": True})
    original_spawn, children = asyncio.create_subprocess_exec, []
    async def spawn(*args, **kwargs):
        child = await original_spawn(sys.executable, "-u", "-c",
            "import sys,time; sys.stdin.readline(); time.sleep(60)", **kwargs)
        children.append(child)
        return child
    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    task = asyncio.create_task(adapter.execute_turn(research_id=rid, agent_id="line-01/implementation",
        role="implementation", task_id="run", turn_id="monitor-1:generation-1",
        prompt="LOCAL CHILD FIXTURE", schema=Reply, runtime_context={"conversation_id": "run:monitor"}))
    try:
        await asyncio.wait_for(ready.wait(), 5)
        task.cancel(reason)
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 5)
        execution = store.list("execution", rid)[0]
        assert execution["error_code"] == expected_code
        assert execution["exit_confirmed"] is True
        assert execution["status"] == "interrupted"  # No fabricated complete model answer.
        assert store.get("run", "run")["state"] == "completed"
        cancelled = next(e for e in store.events(rid) if e["type"] == "agent.cancelled")
        assert cancelled["payload"]["code"] == expected_code
        if reason:
            assert cancelled["payload"]["cancellation_reason"] == "experiment_finished"
            assert "监控" in execution["error_message"]
            assert "研究已停止" not in execution["error_message"]
        else:
            assert not cancelled["payload"].get("cancellation_reason")
        assert not any(e["type"] == "agent.completed" for e in store.events(rid))
        assert not control.status(rid)["unfinished"]
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        for child in children:
            if child.returncode is None:
                await asyncio.to_thread(kill_tree, child.pid)
            await asyncio.wait_for(child.wait(), 5)
        await adapter.close()
        control.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["completed", "execution_failed", "early_stopped", "unknown", "external_cancel"])
async def test_experiment_cleanup_tags_only_observed_experiment_completion(tmp_path, monkeypatch, outcome):
    monkeypatch.setattr("backend.graphs.engine.IMPLEMENTATION_MONITOR_INTERVAL_SECONDS", 0.01)
    store = Store(tmp_path)
    project = store.start_project(store.create_project({
        "topic": "Monitor lifecycle", "mode": "demo", "client_request_id": "monitor-lifecycle",
        "team": {"n": 1, "m1": 1, "m2": 1, "boss_members": 1, "k": 1},
    })["id"])
    rid, run_id = project["id"], "implementation:run-1"
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(rid, project["deadline_at"])
    spec = ExperimentSpec(spec_id="spec", version=1, question="monitor", hypothesis="fixture", fixed={},
        baseline="none", data={}, metrics=["exit"], design={}, monitoring={}, completion_criteria="exit",
        early_stop_rules=[], deadline_at=project["deadline_at"])
    store.put("spec", "spec", spec.model_dump(), rid)
    store.put("allocation", "allocation", {"bound_run_id": run_id}, rid)
    store.put("implementation", "implementation", {"cwd": str(tmp_path), "files": {},
        "entrypoint": "fixture.py", "arguments": [], "code_version": "fixture"}, rid)
    run = {"experiment_run_id": run_id, "state": "running", "research_id": rid, "cwd": str(tmp_path)}
    runner = SimpleNamespace(start=lambda *_: dict(run), status=lambda *_: dict(run),
        collect=lambda *_: {"run": dict(run), "text": "pending", "offset": 0, "next_offset": 7, "log_size": 7})
    engine = ResearchEngine(store, control, runner, SimpleNamespace(), None)
    ready, cancellation = asyncio.Event(), []
    async def observe(*args, **kwargs):
        ready.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError as error:
            cancellation.append(error.args)
            raise
    monkeypatch.setattr(engine, "turn", observe)
    state = {"research_id": rid, "line_id": "line-01", "spec_id": "spec",
        "allocation_id": "allocation", "implementation_id": "implementation"}
    task = asyncio.create_task(engine.run_experiment(state))
    try:
        await asyncio.wait_for(ready.wait(), 10)
        if outcome == "external_cancel":
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, 5)
        elif outcome == "unknown":
            run["state"] = outcome
            with pytest.raises(RuntimeBlocked) as error:
                await asyncio.wait_for(task, 5)
            assert error.value.code == "runner_unknown"
        else:
            run["state"] = outcome
            assert await asyncio.wait_for(task, 5) == {"run_id": run_id}
        finished = outcome in {"completed", "execution_failed", "early_stopped"}
        assert cancellation == [("monitor_run_finished",) if finished else ()]
        assert store.get("run", run_id)["state"] == run["state"]
        assert store.list("run_monitor_window", rid)[0]["status"] == "late"
        assert not store.list("run_monitor", rid)
        assert not store.list("run_stop_intent", rid)
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await engine.live.close()
        control.close()
