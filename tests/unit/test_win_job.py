"""Unit tests for the unified Windows Job Object wrapper in backend.runtime.win_job."""
from __future__ import annotations

import ctypes
import errno
import os
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import psutil
import pytest

from backend.runtime import win_job


PYTHON = getattr(sys, "_base_executable", sys.executable)
ROOT = Path(__file__).resolve().parents[2]


class _OsProxy:
    def __init__(self, **overrides):
        self._overrides = overrides

    def __getattr__(self, name):
        if name in self._overrides:
            return self._overrides[name]
        return getattr(os, name)


def test_win_job_exports_canonical_structures_and_constants():
    assert win_job.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE == 0x2000
    assert win_job.JOB_OBJECT_LIMIT_PROCESS_MEMORY == 0x100
    assert win_job.JOB_OBJECT_LIMIT_JOB_MEMORY == 0x200
    assert win_job.JOB_OBJECT_CPU_RATE_CONTROL_ENABLE == 0x1
    assert win_job.JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP == 0x4
    assert win_job.JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO == 4
    assert win_job.JOB_OBJECT_MSG_PROCESS_MEMORY_LIMIT == 9
    assert win_job.JOB_OBJECT_MSG_JOB_MEMORY_LIMIT == 10

    assert ctypes.sizeof(win_job.IO_COUNTERS) == 48
    assert ctypes.sizeof(win_job.JOBOBJECT_CPU_RATE_CONTROL_INFORMATION) == 8
    assert ctypes.sizeof(win_job.JOBOBJECT_BASIC_ACCOUNTING_INFORMATION) == 48
    assert ctypes.sizeof(win_job.OVERLAPPED) >= 20
    assert ctypes.sizeof(win_job.JOBOBJECT_EXTENDED_LIMIT_INFORMATION) > ctypes.sizeof(
        win_job.JOBOBJECT_BASIC_LIMIT_INFORMATION
    )


def test_posix_platform_guards_fail_closed_with_enosys(monkeypatch):
    monkeypatch.setattr(win_job, "os", _OsProxy(name="posix"))
    monkeypatch.setattr(win_job, "kernel", None)

    for call in (
        lambda: win_job.create_job(),
        lambda: win_job.open_job("Local\\AutoResearch-Posix"),
        lambda: win_job.query_basic_accounting(1),
        lambda: win_job.query_extended_limits(1),
        lambda: win_job.drain_completion_port(1),
        lambda: win_job.terminate_job(1),
    ):
        with pytest.raises(OSError) as exc_info:
            call()
        assert exc_info.value.errno == errno.ENOSYS


def test_input_validation_rejects_invalid_arguments():
    with pytest.raises(ValueError):
        win_job.WinJobObject(0)
    with pytest.raises(ValueError):
        win_job.create_job(name="")
    with pytest.raises(ValueError):
        win_job.create_job(name="Local\\bad\x00job")
    with pytest.raises(ValueError):
        win_job.create_job(memory_bytes=0)
    with pytest.raises(ValueError):
        win_job.create_job(memory_bytes=-1024)
    with pytest.raises(ValueError):
        win_job.create_job(job_memory_bytes=0)
    with pytest.raises(ValueError):
        win_job.create_job(job_memory_bytes=-1)
    with pytest.raises(ValueError):
        win_job.create_job(cpu_rate_percent=0)
    with pytest.raises(ValueError):
        win_job.create_job(cpu_rate_percent=-10)
    with pytest.raises(ValueError):
        win_job.create_job(cpu_rate_percent=float("nan"))
    with pytest.raises(ValueError):
        win_job.create_job(cpu_rate_percent=float("inf"))
    with pytest.raises(ValueError):
        win_job.cpu_rate_percent_for_cores(0)
    with pytest.raises(ValueError):
        win_job.cpu_rate_percent_for_cores(float("nan"))


@pytest.mark.skipif(os.name != "nt", reason="Windows Job Object API")
def test_create_job_sets_limits_cpu_cap_iocp_and_non_inheritable_handle():
    with win_job.create_job(
        kill_on_close=True,
        memory_bytes=64 * 1024 * 1024,
        job_memory_bytes=128 * 1024 * 1024,
        cpu_rate_percent=25.0,
        attach_iocp=True,
    ) as job:
        assert job.handle is not None
        assert job.completion_port is not None
        assert job.closed is False

        limits = job.extended_limits()
        expected_flags = (
            win_job.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
            | win_job.JOB_OBJECT_LIMIT_PROCESS_MEMORY
            | win_job.JOB_OBJECT_LIMIT_JOB_MEMORY
        )
        assert limits.BasicLimitInformation.LimitFlags & expected_flags == expected_flags
        assert limits.ProcessMemoryLimit == 64 * 1024 * 1024
        assert limits.JobMemoryLimit == 128 * 1024 * 1024

        rate = win_job.JOBOBJECT_CPU_RATE_CONTROL_INFORMATION()
        win_job.check_win32(
            win_job.kernel.QueryInformationJobObject(
                job.handle,
                win_job.JobObjectCpuRateControlInformation,
                ctypes.byref(rate),
                ctypes.sizeof(rate),
                None,
            ),
            "Query CPU rate",
        )
        assert rate.ControlFlags == (
            win_job.JOB_OBJECT_CPU_RATE_CONTROL_ENABLE | win_job.JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP
        )
        assert rate.CpuRate == 2500

        handle_flags = win_job.w.DWORD()
        win_job.check_win32(
            win_job.kernel.GetHandleInformation(job.handle, ctypes.byref(handle_flags)),
            "GetHandleInformation",
        )
        assert handle_flags.value & win_job.HANDLE_FLAG_INHERIT == 0

    assert job.closed is True
    assert job.handle is None
    assert job.completion_port is None


@pytest.mark.skipif(os.name != "nt", reason="Windows Job Object API")
def test_create_job_kill_on_close_false_and_exclusive_name_collision():
    name = f"Local\\AutoResearchWinJobTest-{uuid.uuid4()}"
    with win_job.create_job(name=name, kill_on_close=False, exclusive=True) as job:
        limits = job.extended_limits()
        assert limits.BasicLimitInformation.LimitFlags & win_job.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE == 0

        with pytest.raises(OSError) as exc_info:
            win_job.create_job(name=name, exclusive=True)
        assert exc_info.value.errno == win_job.ERROR_ALREADY_EXISTS


def test_create_job_closes_handles_on_partial_setup_failure(monkeypatch):
    closed: list[int] = []
    set_calls = []

    fake_kernel = SimpleNamespace(
        CreateJobObjectW=lambda sa, name: 101,
        SetHandleInformation=lambda handle, mask, flags: 1,
        SetInformationJobObject=lambda handle, cls, buf, size: (set_calls.append(cls) or (0 if cls == 7 else 1)),
        CreateIoCompletionPort=lambda fh, existing, key, threads: 202,
        CloseHandle=lambda handle: closed.append(handle) or 1,
    )
    monkeypatch.setattr(win_job, "os", _OsProxy(name="nt"))
    monkeypatch.setattr(win_job, "kernel", fake_kernel)

    with pytest.raises(OSError):
        win_job.create_job(kill_on_close=True, attach_iocp=True)

    assert set_calls == [win_job.JobObjectExtendedLimitInformation, win_job.JobObjectAssociateCompletionPortInformation]
    assert closed == [202, 101]


@pytest.mark.skipif(os.name != "nt", reason="Windows Job Object API")
def test_assign_process_accounting_open_and_terminate():
    name = f"Local\\AutoResearchWinJobAcct-{uuid.uuid4()}"
    child = subprocess.Popen(
        [PYTHON, "-c", "import time; time.sleep(60)"],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        creationflags=0x08000000,
    )
    try:
        with win_job.create_job(name=name, kill_on_close=True, attach_iocp=True) as job:
            assert job.active_process_count() == 0
            assert job.has_active_processes() is False

            job.assign_process(int(child._handle))
            assert job.active_process_count() == 1
            assert job.has_active_processes() is True

            with win_job.open_job(name, access=win_job.JOB_OBJECT_QUERY) as opened:
                assert opened.active_process_count() == 1
                assert opened.has_active_processes() is True

            limits = job.extended_limits()
            assert limits.PeakJobMemoryUsed > 0

            assert job.terminate(exit_code=42) is True
            assert child.wait(timeout=5) == 42
            assert job.active_process_count() == 0
            assert job.has_active_processes() is False

        with pytest.raises(OSError) as missing:
            win_job.open_job(name, access=win_job.JOB_OBJECT_QUERY)
        assert missing.value.errno == win_job.ERROR_FILE_NOT_FOUND
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=5)


@pytest.mark.skipif(os.name != "nt", reason="Windows Job Object API")
def test_assign_current_process_and_detach_kills_descendant_on_exit(tmp_path):
    pid_file = tmp_path / "descendant.pid"
    script = (
        "import subprocess, sys; from pathlib import Path; "
        "from backend.runtime.win_job import create_job; "
        "job = create_job(kill_on_close=True); "
        "job.assign_current_process(); "
        "assert job.has_active_processes(); "
        f"p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'], "
        "stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL); "
        f"Path({str(pid_file)!r}).write_text(str(p.pid), encoding='utf-8'); "
        "raw = job.detach(); "
        "assert raw and job.closed"
    )
    result = subprocess.run(
        [PYTHON, "-c", script],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=10,
        creationflags=0x08000000,
    )
    assert result.returncode == 0, result.stderr
    descendant_pid = int(pid_file.read_text(encoding="utf-8"))
    deadline = time.monotonic() + 3.0
    while psutil.pid_exists(descendant_pid) and time.monotonic() < deadline:
        time.sleep(0.02)
    assert not psutil.pid_exists(descendant_pid)


def test_iocp_drain_and_poll_oom_event(monkeypatch):
    packets = iter([
        (win_job.JOB_OBJECT_MSG_NEW_PROCESS, 1, 100),
        (win_job.JOB_OBJECT_MSG_PROCESS_MEMORY_LIMIT, 1, 101),
        (win_job.JOB_OBJECT_MSG_EXIT_PROCESS, 1, 100),
        (win_job.JOB_OBJECT_MSG_JOB_MEMORY_LIMIT, 1, 202),
    ])

    def fake_gqcs(port, msg_ptr, key_ptr, pid_ptr, timeout):
        assert port == 77
        assert timeout == 0
        try:
            msg, key, pid = next(packets)
        except StopIteration:
            return 0
        msg_ptr._obj.value = msg
        key_ptr._obj.value = key
        pid_ptr._obj.value = pid
        return 1

    monkeypatch.setattr(win_job, "os", _OsProxy(name="nt"))
    monkeypatch.setattr(win_job, "kernel", SimpleNamespace(GetQueuedCompletionStatus=fake_gqcs))

    job = win_job.WinJobObject(handle=55, completion_port=77, owns_handles=False)
    first = job.poll_oom_event()
    second = job.poll_oom_event()
    third = job.poll_oom_event()
    assert first is not None and first["message"] == win_job.JOB_OBJECT_MSG_PROCESS_MEMORY_LIMIT and first["pid"] == 101
    assert first["source"] == "windows_job_memory_limit"
    assert second is not None and second["message"] == win_job.JOB_OBJECT_MSG_JOB_MEMORY_LIMIT and second["pid"] == 202
    assert third is None

    packets = iter([(6, 1, 1), (7, 1, 1), (8, 1, 1)])
    drained = job.drain_completion_events(max_events=2)
    assert [item["message"] for item in drained] == [6, 7]


def test_idempotent_threadsafe_close_and_post_close_guards(monkeypatch):
    closed: list[int] = []
    close_lock = threading.Lock()

    def fake_close(handle):
        with close_lock:
            closed.append(handle)
        return 1

    monkeypatch.setattr(win_job, "os", _OsProxy(name="nt"))
    monkeypatch.setattr(win_job, "kernel", SimpleNamespace(CloseHandle=fake_close))

    job = win_job.WinJobObject(handle=11, completion_port=22, owns_handles=True)
    barrier = threading.Barrier(8)

    def worker():
        barrier.wait()
        job.close()

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5)
    job.close()

    assert closed == [11, 22]
    assert job.closed is True
    assert job.handle is None
    assert job.completion_port is None
    assert job.drain_completion_events() == []
    assert job.poll_oom_event() is None
    assert job.terminate(check=False) is False

    for call in (
        lambda: job.active_process_count(),
        lambda: job.terminate(check=True),
        lambda: job.detach(),
    ):
        with pytest.raises(OSError) as exc_info:
            call()
        assert exc_info.value.errno == errno.EBADF


def test_detach_transfers_handle_ownership_without_closing_job(monkeypatch):
    closed: list[int] = []
    monkeypatch.setattr(win_job, "os", _OsProxy(name="nt"))
    monkeypatch.setattr(
        win_job,
        "kernel",
        SimpleNamespace(CloseHandle=lambda handle: closed.append(handle) or 1),
    )

    job = win_job.WinJobObject(handle=55, completion_port=66, owns_handles=True)
    raw = job.detach()
    assert raw == 55
    assert job.closed is True
    assert job.handle is None
    assert job.completion_port is None
    assert closed == [66]

    job.close()
    assert closed == [66]


def test_win_job_imports_safely_when_os_name_is_posix_at_import_time():
    code = (
        "import ctypes, os, pathlib, shutil, subprocess; "
        "os.name = 'posix'; "
        "ctypes.__dict__.pop('WinDLL', None); "
        "import backend.runtime.win_job as wj; "
        "assert wj.kernel is None; "
        "assert wj.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE == 0x2000; "
        "import backend.adapters.runtime_job as rj; "
        "assert rj.kernel is None; "
        "import backend.runtime.processes as pr; "
        "assert hasattr(pr, 'ManagedProcess')"
    )
    result = subprocess.run(
        [PYTHON, "-c", code],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=5,
        creationflags=0x08000000 if os.name == "nt" else 0,
    )
    assert result.returncode == 0, result.stderr


def test_sdk_child_script_imports_win_job_when_run_outside_repo_cwd(tmp_path):
    sdk_child_path = ROOT / "backend" / "adapters" / "sdk_child.py"
    result = subprocess.run(
        [PYTHON, str(sdk_child_path)],
        cwd=tmp_path,
        input="",
        capture_output=True,
        text=True,
        timeout=5,
        creationflags=0x08000000 if os.name == "nt" else 0,
    )
    # Empty stdin yields structured read_payload error rather than ImportError.
    assert "ModuleNotFoundError" not in result.stderr
    assert "ImportError" not in result.stderr

