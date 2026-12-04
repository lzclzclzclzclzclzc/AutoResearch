"""Unit tests for P0.11 process exit containment and handle cleanup."""
from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
from types import SimpleNamespace

import psutil
import pytest
from pydantic import BaseModel

from backend.adapters import dsh
from backend.adapters.dsh import DshRuntimeAdapter, RuntimeBlocked, kill_tree
from backend.persistence.store import Store
from backend.runtime import processes as processes_mod
from backend.runtime.control import ControlSupervisor
from backend.runtime.processes import ManagedProcess
from backend.runtime.runner import RunnerSupervisor
from packages.contracts.research import ExperimentSpec, digest


class _Reply(BaseModel):
    ok: bool


class _OsProxy:
    def __init__(self, **overrides):
        self._overrides = overrides

    def __getattr__(self, name):
        if name in self._overrides:
            return self._overrides[name]
        return getattr(os, name)


def _setup_dsh_scene(tmp_path, monkeypatch, *, runner=object()):
    store = Store(tmp_path)
    project = store.start_project(
        store.create_project({
            "topic": "Process containment unit fixture",
            "mode": "live",
            "client_request_id": "p011-unit",
        })["id"]
    )
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(project["id"], project["deadline_at"])
    adapter = DshRuntimeAdapter(
        store,
        control,
        SimpleNamespace(get_secret=lambda *args, **kwargs: "synthetic-key"),
        runner=runner,
    )
    adapter.gateway = SimpleNamespace(
        url="http://127.0.0.1:1",
        register=lambda **kwargs: "synthetic-capability",
        revoke=lambda *args, **kwargs: None,
        last_message=lambda *_: None,
        close=lambda: None,
    )
    monkeypatch.setattr(adapter, "availability", lambda: {"available": True, "mode": "unit"})
    return store, control, project, adapter


def test_kill_tree_preserves_populated_receipt_when_process_already_exited(monkeypatch):
    def vanished(pid):
        raise psutil.NoSuchProcess(pid)

    monkeypatch.setattr(psutil, "Process", vanished)

    populated = {
        "process_tree": [{"pid": 999991, "pid_create_time": 123.45}],
        "process_tree_complete": True,
    }
    assert kill_tree(999991, receipt=populated) is True
    assert populated["process_tree_complete"] is True
    assert populated["process_tree"] == [{"pid": 999991, "pid_create_time": 123.45}]

    empty = {}
    assert kill_tree(999991, receipt=empty) is False
    assert empty["process_tree_complete"] is False
    assert empty["process_tree"] == []


@pytest.mark.asyncio
async def test_pre_handshake_sdk_child_crash_confirms_exit_instead_of_execution_unknown(tmp_path, monkeypatch):
    store, control, project, adapter = _setup_dsh_scene(tmp_path, monkeypatch)
    original_spawn = asyncio.create_subprocess_exec
    calls = []
    real_process_cls = psutil.Process

    async def spawn_crashing_first(*args, **kwargs):
        calls.append(len(calls))
        if len(calls) == 1:
            proc = await original_spawn(
                sys.executable, "-c", "import sys; sys.stderr.write('boom before handshake\\n'); sys.exit(2)", **kwargs
            )
            await proc.wait()
            return proc
        return await original_spawn(
            sys.executable,
            "-u",
            "-c",
            "import json,sys; json.loads(sys.stdin.readline()); "
            "print(json.dumps({'type':'result','finish_reason':'completed','final_response':'{\"ok\":true}'}),flush=True)",
            **kwargs,
        )

    def maybe_missing_process(pid=None):
        if pid is not None and len(calls) == 1:
            raise psutil.NoSuchProcess(pid)
        return real_process_cls(pid)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn_crashing_first)
    monkeypatch.setattr(dsh.psutil, "Process", maybe_missing_process)
    try:
        args = dict(
            research_id=project["id"],
            agent_id="boss/member-01",
            role="boss",
            task_id="pre-handshake-task",
            turn_id="turn-1",
            prompt="hello",
            schema=_Reply,
        )
        with pytest.raises(RuntimeBlocked) as exc_info:
            await asyncio.wait_for(adapter.execute_turn(**args), 5)
        assert exc_info.value.code == "dsh_interrupted"

        execution = store.list("execution", project["id"])[0]
        assert execution["status"] == "failed"
        assert execution["exit_confirmed"] is True
        assert execution["exit_receipt"]["kind"] == "runtime_never_started"
        assert execution["exit_receipt"]["owner_exit_code"] == 2
        assert "boom before handshake" in execution["error"]["diagnostics"]["stderr_tail"]
        assert not adapter.processes
        assert not control.status(project["id"])["unfinished"]

        # The session must remain usable without execution_unknown deadlock.
        result = await asyncio.wait_for(adapter.execute_turn(**{**args, "task_id": "next-task"}), 5)
        assert result == {"ok": True}
    finally:
        await adapter.close()
        control.close()


@pytest.mark.asyncio
async def test_pre_runtime_start_gateway_error_confirms_never_started_exit(tmp_path, monkeypatch):
    store, control, project, adapter = _setup_dsh_scene(tmp_path, monkeypatch, runner=None)
    original_spawn = asyncio.create_subprocess_exec
    spawned = []

    async def spawn_waiting(*args, **kwargs):
        proc = await original_spawn(sys.executable, "-c", "import sys; sys.stdin.readline()", **kwargs)
        spawned.append(proc)
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn_waiting)
    try:
        with pytest.raises(RuntimeBlocked) as exc_info:
            await asyncio.wait_for(
                adapter.execute_turn(
                    research_id=project["id"],
                    agent_id="boss/member-01",
                    role="boss",
                    task_id="gateway-missing",
                    turn_id="turn-1",
                    prompt="hello",
                    schema=_Reply,
                ),
                5,
            )
        assert exc_info.value.code == "tool_gateway_missing"
        execution = store.list("execution", project["id"])[0]
        assert execution["status"] == "failed"
        assert execution["exit_confirmed"] is True
        assert execution["exit_receipt"]["kind"] == "runtime_never_started"
        assert spawned[0].returncode is not None
    finally:
        for proc in spawned:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
        await adapter.close()
        control.close()


@pytest.mark.asyncio
async def test_posix_collect_owner_exit_confirms_already_exited_and_polling_process_group(tmp_path, monkeypatch):
    adapter = DshRuntimeAdapter(SimpleNamespace(data_dir=tmp_path, list=lambda *_: []), None, None)

    killpg_calls = []
    probe_results = iter([ProcessLookupError()])

    def fake_killpg(pgid, sig):
        killpg_calls.append((pgid, sig))
        if sig == 0:
            outcome = next(probe_results, ProcessLookupError())
            if isinstance(outcome, BaseException):
                raise outcome
            return None
        raise ProcessLookupError()

    monkeypatch.setattr(dsh, "os", _OsProxy(name="posix", killpg=fake_killpg))
    monkeypatch.setattr(dsh, "signal", SimpleNamespace(SIGKILL=9))

    async def wait_done():
        return 0

    proc = SimpleNamespace(pid=43210, returncode=0, wait=wait_done)
    receipt = {}
    confirmed = await adapter._collect_owner_exit("exec-posix-1", proc, receipt)
    assert confirmed is True
    assert receipt["exit_receipt"] == {
        "kind": "posix_process_group",
        "execution_attempt_id": "exec-posix-1",
        "pgid": 43210,
        "owner_exit_code": 0,
    }
    assert killpg_calls == [(43210, 9), (43210, 0)]

    # Verify polling waits for a lingering group member to disappear before confirming.
    killpg_calls.clear()
    probe_results = iter([None, ProcessLookupError()])
    receipt2 = {}
    assert await adapter._collect_owner_exit("exec-posix-2", proc, receipt2) is True
    assert killpg_calls == [(43210, 9), (43210, 0), (43210, 0)]

    # PermissionError on probe fails closed instead of confirming exit.
    probe_results = iter([PermissionError("denied")])
    assert await adapter._collect_owner_exit("exec-posix-3", proc, {}) is False


def test_posix_managed_process_defer_creation_terminate_never_calls_killpg_zero(tmp_path, monkeypatch):
    killpg_calls = []

    def forbid_killpg(pgid, sig):
        killpg_calls.append((pgid, sig))
        raise AssertionError(f"os.killpg({pgid}, {sig}) must not be called when pid <= 0")

    monkeypatch.setattr(processes_mod, "os", _OsProxy(name="posix", killpg=forbid_killpg))
    log_path = tmp_path / "deferred.log"
    proc = ManagedProcess([sys.executable, "-c", "pass"], tmp_path, log_path, defer_creation=True)
    try:
        assert proc.pid == 0
        assert proc.poll() is None
        assert proc.tree_alive() is False
        assert proc.terminate() is True
        assert killpg_calls == []
    finally:
        proc.close()
        assert proc.poll() is None


def test_posix_managed_process_pipe_resume_and_poll_caches_exit_code(tmp_path, monkeypatch):
    read_fds = []
    write_fds = []
    written = []
    closed_fds = []
    popen_calls = []
    next_fd = iter([(101, 102)])

    def fake_pipe():
        return next(next_fd)

    def fake_write(fd, data):
        written.append((fd, data))
        return len(data)

    def fake_close(fd):
        closed_fds.append(fd)

    class FakePopen:
        def __init__(self, args, **kwargs):
            popen_calls.append((args, kwargs))
            self.pid = 54321
            self._polled = 7

        def poll(self):
            return self._polled

        def wait(self, timeout=None):
            return self._polled

    monkeypatch.setattr(
        processes_mod,
        "os",
        _OsProxy(name="posix", pipe=fake_pipe, write=fake_write, close=fake_close, killpg=lambda *_: (_ for _ in ()).throw(ProcessLookupError())),
    )
    monkeypatch.setattr(processes_mod.subprocess, "Popen", FakePopen)
    monkeypatch.setattr(processes_mod, "process_identity", lambda pid: 999.0 if pid == 54321 else None)
    monkeypatch.setattr(processes_mod, "identity_alive", lambda pid, ct: False)

    log_path = tmp_path / "posix.log"
    proc = ManagedProcess([sys.executable, "-c", "pass"], tmp_path, log_path, defer_creation=True)
    proc.create_suspended()
    proc.capture_identity()
    assert len(popen_calls) == 1
    cmd, kwargs = popen_calls[0]
    assert kwargs["pass_fds"] == (101,)
    assert kwargs["start_new_session"] is True
    assert "os.read(fd,1)" in cmd[2]
    assert "SIGSTOP" not in cmd[2]
    assert cmd[3] == "101"
    # Parent closes read end immediately after Popen, keeping write end open for resume().
    assert closed_fds == [101]
    assert proc._resume_write_fd == 102

    proc.resume()
    assert written == [(102, b"1")]
    assert closed_fds == [101, 102]
    assert proc._resume_write_fd is None

    assert proc.poll() == 7
    proc.close()
    assert proc.poll() == 7


def test_posix_managed_process_close_without_resume_closes_write_fd_without_signaling(tmp_path, monkeypatch):
    written = []
    closed_fds = []

    class FakePopen:
        def __init__(self, args, **kwargs):
            self.pid = 65432

        def poll(self):
            return None

    monkeypatch.setattr(
        processes_mod,
        "os",
        _OsProxy(name="posix", pipe=lambda: (201, 202), write=lambda fd, data: written.append((fd, data)) or 1, close=lambda fd: closed_fds.append(fd)),
    )
    monkeypatch.setattr(processes_mod.subprocess, "Popen", FakePopen)

    log_path = tmp_path / "unresumed.log"
    proc = ManagedProcess([sys.executable, "-c", "pass"], tmp_path, log_path, defer_creation=True)
    proc.create_suspended()
    assert closed_fds == [201]
    proc.close()
    assert written == []
    assert closed_fds == [201, 202]
    assert proc._resume_write_fd is None


def test_runner_pre_create_failure_closes_prepared_process_without_leaking_handles(tmp_path, monkeypatch):
    store = Store(tmp_path)
    project = store.start_project(
        store.create_project({"client_request_id": "runner-precreate", "topic": "Cleanup", "mode": "demo"})["id"]
    )
    rid = project["id"]
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(rid, project["deadline_at"])
    spec = ExperimentSpec(
        spec_id="spec-precreate",
        version=1,
        question="Cleanup check",
        hypothesis="No handle leak",
        fixed={"steps": 1},
        baseline="none",
        data={"source": "synthetic"},
        metrics=["elapsed"],
        design={"method": "sleep"},
        monitoring={"signal": "stdout"},
        completion_criteria="exits",
        deadline_at=project["deadline_at"],
    )
    store.put("spec", spec.spec_id, {**spec.model_dump(), "spec_hash": digest(spec.model_dump()), "line_id": "line-01"}, rid)
    runner = RunnerSupervisor(tmp_path, control)
    try:
        allocation = runner.request_allocation({
            "research_id": rid,
            "implementation_agent_id": "line-01/implementation",
            "line_id": "line-01",
            "spec_id": spec.spec_id,
            "spec_version": 1,
            "spec_hash": digest(spec.model_dump()),
            "cpu_cores": 1,
            "memory_bytes": 268435456,
            "control_generation": 1,
            "resource_request_id": "req-precreate",
            "gpu_count": 0,
        })

        prepared_instances = []
        original_factory = runner._process_factory

        def tracking_factory(*args, **kwargs):
            proc = original_factory(*args, **kwargs)
            prepared_instances.append(proc)
            return proc

        monkeypatch.setattr(runner, "_process_factory", tracking_factory)
        monkeypatch.setattr(
            runner,
            "_assert_local_gate",
            lambda run: (_ for _ in ()).throw(RuntimeError("Simulated local gate failure before create_suspended")),
        )

        payload = {
            **allocation,
            "experiment_run_id": "run-precreate-fail",
            "start_operation_id": "start-precreate-fail",
            "code_version": "code-v1",
            "cwd": str(tmp_path),
            "command": [sys.executable, "-c", "pass"],
        }
        result = runner.start(payload)
        assert result["state"] == "execution_failed"
        assert len(prepared_instances) == 1
        prepared = prepared_instances[0]
        assert prepared.pid == 0
        assert prepared.closed is True
        assert prepared.job is None
        assert prepared.completion_port is None
        assert getattr(prepared, "_inheritable", []) == []
        assert getattr(prepared, "_log", None) is None
        assert "run-precreate-fail" not in runner._processes
        assert runner.resources()["allocations"][0]["state"] == "released"
    finally:
        runner.close()
        control.close()
