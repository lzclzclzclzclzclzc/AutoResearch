"""Real local child failure -> safe persisted event, without a model request."""
import asyncio
import json
import sys
from types import SimpleNamespace

import pytest
from pydantic import BaseModel

from backend.adapters.dsh import DshRuntimeAdapter, RuntimeBlocked
from backend.persistence.store import Store
from backend.runtime.control import ControlSupervisor


class Reply(BaseModel):
    ok: bool


@pytest.mark.asyncio
@pytest.mark.parametrize("wire_error", [True, False])
async def test_runtime_diagnostics_reach_execution_and_failure_event(tmp_path, monkeypatch, wire_error):
    store = Store(tmp_path)
    project = store.start_project(store.create_project({"client_request_id": "diagnostic-fixture",
        "topic": "local only", "mode": "live"})["id"])
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(project["id"], project["deadline_at"])
    secret, capability = "test-api-secret", "test-tool-capability"
    adapter = DshRuntimeAdapter(store, control, SimpleNamespace(get_secret=lambda *a, **k: secret), runner=object())
    adapter.gateway = SimpleNamespace(url="http://127.0.0.1:1", register=lambda **k: capability,
        revoke=lambda *a, **k: None, last_message=lambda *_: None, close=lambda: None)
    monkeypatch.setattr(adapter, "availability", lambda: {"available": True})
    spawn = asyncio.create_subprocess_exec
    async def fixture_spawn(*args, **kwargs):
        code = ("import sys,json,time; p=json.loads(sys.stdin.readline()); "
            "print(json.dumps({'type':'runtime_phase','phase':'resume_session'}),flush=True); "
            "print('older noise\\n'*1800+'native startup failed '+p['api_key']+' '+p['gateway_token'],file=sys.stderr,flush=True); "
            + ("print(json.dumps({'type':'error','code':'dsh_runtime_error','message':'runtime startup failed','diagnostics':"
               "{'phase':'resume_session','exception_type':'TransportClosedError','exception_message':'plugin import failed '+p['api_key'],"
               "'traceback':[{'file':'client.py','line':100,'function':'start'}]}}),flush=True);time.sleep(30)"
               if wire_error else "sys.exit(17)"))
        return await spawn(sys.executable, "-u", "-c", code, **kwargs)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", fixture_spawn)
    try:
        with pytest.raises(RuntimeBlocked):
            await asyncio.wait_for(adapter.execute_turn(research_id=project["id"], agent_id="boss/member-01",
                role="boss", task_id="diagnostic-task", turn_id="first", prompt="private test prompt", schema=Reply), 15)
        execution = store.list("execution", project["id"])[0]
        assert "diagnostics" in execution["error"]
        details = execution["error"]["diagnostics"]
        assert details["phase"] == "resume_session"
        assert details["session_id"] == execution["session_id"]
        assert details["execution_attempt_id"] == execution["execution_attempt_id"]
        assert "native startup failed" in details["stderr_tail"]
        if wire_error:
            assert details["exception_type"] == "TransportClosedError"
            assert "plugin import failed" in details["exception_message"]
        else:
            assert details["owner_exit_code"] == 17
        events = store.events(project["id"], limit=1000)
        failed = next(e["payload"] for e in events if e["type"] == "agent.failed")
        assert failed["diagnostics"] == details
        assert secret not in json.dumps(events) and capability not in json.dumps(events)
        assert secret not in json.dumps(execution) and capability not in json.dumps(execution)
    finally:
        await adapter.close()
        control.close()


@pytest.mark.asyncio
async def test_cancelling_stderr_drain_still_archives_and_cleans_execution(tmp_path, monkeypatch):
    from backend.adapters import dsh

    store = Store(tmp_path)
    project = store.start_project(store.create_project({"client_request_id": "diagnostic-cancel",
        "topic": "local only", "mode": "live"})["id"])
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(project["id"], project["deadline_at"])
    adapter = DshRuntimeAdapter(store, control, SimpleNamespace(get_secret=lambda *a, **k: "dummy-key"), runner=object())
    revoked = []
    adapter.gateway = SimpleNamespace(url="http://127.0.0.1:1", register=lambda **k: "dummy-capability",
        revoke=lambda *a, **k: revoked.append(a[0]), last_message=lambda *_: None, close=lambda: None)
    monkeypatch.setattr(adapter, "availability", lambda: {"available": True})
    spawn = asyncio.create_subprocess_exec

    async def fixture_spawn(*args, **kwargs):
        return await spawn(sys.executable, "-u", "-c", "import sys; sys.stdin.readline()", **kwargs)

    async def held_stderr(stream, tail):
        # Model a pipe still held by a descendant after the owner has exited.
        await asyncio.Future()

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fixture_spawn)
    monkeypatch.setattr(dsh, "_read_stderr_tail", held_stderr)
    task = asyncio.create_task(adapter.execute_turn(research_id=project["id"], agent_id="boss/member-01",
        role="boss", task_id="cancel-task", turn_id="first", prompt="local fixture", schema=Reply))
    try:
        async def owner_exited():
            while not adapter.processes or next(iter(adapter.processes.values())).returncode is None:
                await asyncio.sleep(.01)
            await asyncio.sleep(.05)
        await asyncio.wait_for(owner_exited(), 10)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        execution = store.list("execution", project["id"])[0]
        assert execution["status"] == "interrupted" and execution["exit_confirmed"]
        assert any(event["type"] == "agent.cancelled" for event in store.events(project["id"], limit=1000))
        assert not adapter.processes and revoked == ["dummy-capability"]
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await adapter.close()
        control.close()
