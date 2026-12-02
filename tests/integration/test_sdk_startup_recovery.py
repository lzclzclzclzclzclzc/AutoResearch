"""Startup cleanup uses Job evidence even when the owner exits before enumeration."""
import asyncio
import json
import os
import sqlite3
import sys
from types import SimpleNamespace

import pytest
from pydantic import BaseModel

from backend.adapters.dsh import DshRuntimeAdapter, RuntimeBlocked
from backend.persistence.store import Store
from backend.runtime.control import ControlSupervisor


class Reply(BaseModel):
    ok: bool


@pytest.mark.skipif(os.name != "nt", reason="Windows Job exit receipt")
@pytest.mark.asyncio
@pytest.mark.parametrize("failure_mode", ["contained", "preflight", "wrong_receipt"])
async def test_fast_contained_error_is_confirmed_and_session_can_continue(tmp_path, monkeypatch, failure_mode):
    store = Store(tmp_path)
    project = store.start_project(store.create_project({"client_request_id": "fast-startup-error",
        "topic": "local fixture", "mode": "live"})["id"])
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(project["id"], project["deadline_at"])
    adapter = DshRuntimeAdapter(store, control, SimpleNamespace(get_secret=lambda *a, **k: "fixture-key"), runner=object())
    adapter.gateway = SimpleNamespace(url="http://127.0.0.1:1", register=lambda **k: "fixture-capability",
        revoke=lambda *a, **k: None, last_message=lambda *_: None, close=lambda: None)
    monkeypatch.setattr(adapter, "availability", lambda: {"available": True})
    spawn = asyncio.create_subprocess_exec
    attempts = []

    async def fixture_spawn(*args, **kwargs):
        early_error = not attempts and failure_mode != "contained"
        script = "import json,sys\np=json.loads(sys.stdin.readline())\n"
        if not early_error:
            script += """
if p.get('runtime_job_name'):
    from backend.adapters.runtime_job import attach_runtime_job
    attach_runtime_job(p['runtime_job_name'])
    print(json.dumps({'type':'runtime_ready','execution_attempt_id':p['execution_attempt_id']}),flush=True)
    ack=json.loads(sys.stdin.readline())
    assert ack['type']=='runtime_start' and ack['execution_attempt_id']==p['execution_attempt_id']
"""
        script += ("print(json.dumps({'type':'error','code':'dsh_runtime_error','message':'fixture startup failure',"
            "'runtime_never_started':" + str(early_error) + ", 'execution_attempt_id':"
            + ("'wrong-attempt'" if failure_mode == "wrong_receipt" else "p['execution_attempt_id']") + ","
            "'diagnostics':{'phase':'start_runtime','exception_type':'TransportClosedError','exception_message':'closed before session'}}),flush=True)\nsys.exit(17)"
            if not attempts else
            "print(json.dumps({'type':'result','finish_reason':'completed','final_response':'{\"ok\":true}'}),flush=True)")
        proc = await spawn(sys.executable, "-u", "-c", script, **kwargs)
        attempts.append(proc)
        return proc

    def lost_tree(pid, *, receipt=None):
        if receipt is not None:
            receipt.update(process_tree=[], process_tree_complete=False)
        return False

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fixture_spawn)
    monkeypatch.setattr("backend.adapters.dsh.kill_tree", lost_tree)
    arguments = dict(research_id=project["id"], agent_id="boss/member-01", role="boss",
        task_id="first", turn_id="first", prompt="local fixture", schema=Reply)
    try:
        with pytest.raises(RuntimeBlocked) as caught:
            await asyncio.wait_for(adapter.execute_turn(**arguments), 15)
        if failure_mode == "wrong_receipt":
            assert caught.value.code == "execution_unknown"
            assert store.list("execution", project["id"])[0]["exit_confirmed"] is False
            assert control.status(project["id"])["unfinished"]
            return
        assert caught.value.code == "dsh_runtime_error"
        first = store.list("execution", project["id"])[0]
        assert first["status"] == "failed" and first["exit_confirmed"] is True
        assert first["exit_receipt"]["kind"] == ("windows_job" if failure_mode == "contained" else "runtime_never_started")
        if failure_mode == "contained":
            assert first["exit_receipt"]["active_processes"] == 0
        assert not control.status(project["id"])["unfinished"]
        assert not adapter.processes
        assert await asyncio.wait_for(adapter.execute_turn(**{**arguments, "task_id": "second"}), 15) == {"ok": True}
    finally:
        await adapter.close()
        control.close()


@pytest.mark.asyncio
async def test_overlapping_exit_checks_share_one_cleanup_receipt(tmp_path):
    adapter = DshRuntimeAdapter(SimpleNamespace(data_dir=tmp_path, list=lambda *_: []), None, None)
    entered, release = asyncio.Event(), asyncio.Event()
    terminations = []
    job = SimpleNamespace(terminate=lambda **_: terminations.append(True) or True)
    adapter.runtime_jobs["attempt"] = job
    adapter.attached_jobs.add("attempt")

    async def wait():
        entered.set()
        await release.wait()
        return 17

    proc = SimpleNamespace(wait=wait, returncode=17)
    first, second = {}, {}
    one = asyncio.create_task(adapter._confirm_owner_exit("attempt", proc, first))
    await asyncio.wait_for(entered.wait(), 2)
    two = asyncio.create_task(adapter._confirm_owner_exit("attempt", proc, second))
    await asyncio.sleep(0)
    release.set()
    assert await asyncio.gather(one, two) == [True, True]
    assert len(terminations) == 1
    assert first == second
    assert first["exit_receipt"]["active_processes"] == 0


@pytest.mark.asyncio
async def test_busy_business_lookup_does_not_prevent_os_exit_confirmation(tmp_path, monkeypatch):
    adapter = DshRuntimeAdapter(SimpleNamespace(data_dir=tmp_path, list=lambda *_: []), None, None)
    terminations = []
    adapter.runtime_jobs["attempt"] = SimpleNamespace(
        terminate=lambda **_: terminations.append(True) or True, close=lambda: None)
    adapter.attached_jobs.add("attempt")

    def busy_lookup(*_):
        raise sqlite3.OperationalError("database is locked")

    async def wait():
        return 17

    monkeypatch.setattr(adapter, "get_execution", busy_lookup)
    receipt = {}
    assert await adapter._confirm_owner_exit("attempt", SimpleNamespace(wait=wait, returncode=17), receipt)
    adapter._release_runtime_job("attempt")
    assert terminations == [True]
    assert receipt["exit_receipt"]["active_processes"] == 0


@pytest.mark.skipif(os.name != "nt", reason="Windows Job exit receipt")
@pytest.mark.asyncio
async def test_concurrent_cancel_cannot_downgrade_confirmed_turn_cleanup(tmp_path, monkeypatch):
    store = Store(tmp_path)
    project = store.start_project(store.create_project({"client_request_id": "concurrent-cleanup",
        "topic": "local fixture", "mode": "live"})["id"])
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(project["id"], project["deadline_at"])
    adapter = DshRuntimeAdapter(store, control, SimpleNamespace(get_secret=lambda *a, **k: "fixture-key"), runner=object())
    adapter.gateway = SimpleNamespace(url="http://127.0.0.1:1", register=lambda **k: "fixture-capability",
        revoke=lambda *a, **k: None, last_message=lambda *_: None, close=lambda: None)
    monkeypatch.setattr(adapter, "availability", lambda: {"available": True})
    spawn = asyncio.create_subprocess_exec
    owner_exited, release_wait = asyncio.Event(), asyncio.Event()

    async def fixture_spawn(*args, **kwargs):
        script = '''import json,sys
from backend.adapters.runtime_job import attach_runtime_job
p=json.loads(sys.stdin.readline())
attach_runtime_job(p['runtime_job_name'])
print(json.dumps({'type':'runtime_ready','execution_attempt_id':p['execution_attempt_id']}),flush=True)
assert json.loads(sys.stdin.readline())['type']=='runtime_start'
print(json.dumps({'type':'error','code':'dsh_runtime_error','message':'fixture failure'}),flush=True)
sys.exit(17)
'''
        proc = await spawn(sys.executable, "-u", "-c", script, **kwargs)
        original_wait = proc.wait

        async def paused_wait():
            result = await original_wait()
            if not owner_exited.is_set():
                owner_exited.set()
                await release_wait.wait()
            return result

        proc.wait = paused_wait
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fixture_spawn)
    # A late root-only snapshot cannot independently prove descendant exit.
    monkeypatch.setattr("backend.adapters.dsh.kill_tree", lambda *a, **k: False)
    turn = asyncio.create_task(adapter.execute_turn(research_id=project["id"], agent_id="boss/member-01",
        role="boss", task_id="first", turn_id="first", prompt="local fixture", schema=Reply))
    try:
        await asyncio.wait_for(owner_exited.wait(), 10)
        record = store.list("execution", project["id"])[0]
        # Cancellation independently observes the now-empty Job and persists
        # its receipt while execute_turn still awaits owner exit completion.
        cancelled = await asyncio.wait_for(adapter.cancel_execution(record["execution_attempt_id"]), 2)
        assert cancelled["exit_confirmed"]
        release_wait.set()
        with pytest.raises(RuntimeBlocked) as caught:
            await asyncio.wait_for(turn, 5)
        assert caught.value.code == "dsh_runtime_error"
        final = store.get("execution", record["id"])
        assert final["exit_confirmed"] is True
        assert final["status"] != "unknown"
        assert not control.status(project["id"])["unfinished"]
        assert not adapter.runtime_jobs
    finally:
        release_wait.set()
        await asyncio.gather(turn, return_exceptions=True)
        await adapter.close()
        control.close()
