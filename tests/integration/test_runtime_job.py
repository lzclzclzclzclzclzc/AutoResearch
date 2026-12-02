"""Windows Job lifetimes use disposable local Python children, never model calls."""
from __future__ import annotations

import importlib
import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

import psutil
import pytest


pytestmark = pytest.mark.skipif(os.name != "nt", reason="Windows Job containment")
ROOT = Path(__file__).resolve().parents[2]
# Windows venv python.exe is a launcher with a different PID from its interpreter.
PYTHON = getattr(sys, "_base_executable", sys.executable)
CHILD = """
import json, os, subprocess, sys, time
from pathlib import Path
from backend.adapters.runtime_job import attach_runtime_job
attach_runtime_job(sys.argv[1])
descendant = subprocess.Popen(
    [sys._base_executable, '-c', 'import time; time.sleep(60)'],
    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    creationflags=0x08000000,
)
Path(sys.argv[2]).write_text(json.dumps({'root': os.getpid(), 'descendant': descendant.pid}))
if sys.argv[3] == 'stay':
    time.sleep(60)
"""


def load_runtime_job_module():
    try:
        return importlib.import_module("backend.adapters.runtime_job")
    except ModuleNotFoundError as error:
        if error.name != "backend.adapters.runtime_job":
            raise
        pytest.fail("The parent-owned Windows RuntimeJob helper is missing")


@pytest.fixture
def runtime_job_module():
    return load_runtime_job_module()


def wait_until(predicate, timeout=3.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return bool(predicate())


@pytest.fixture
def local_children(tmp_path):
    children, descendant_identities = [], []

    def spawn(job, mode="exit"):
        receipt_path = tmp_path / f"child-{len(children)}.json"
        child = subprocess.Popen(
            [PYTHON, "-u", "-c", CHILD, job.name, str(receipt_path), mode],
            cwd=ROOT, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE, creationflags=0x08000000,
        )
        children.append(child)
        if not wait_until(receipt_path.exists):
            child.kill()
            _, stderr = child.communicate(timeout=3)
            pytest.fail(f"Local child did not join Job: {stderr.decode(errors='replace')}")
        receipt = json.loads(receipt_path.read_text())
        assert receipt["root"] == child.pid != os.getpid()
        descendant = psutil.Process(receipt["descendant"])
        descendant_identities.append((descendant.pid, descendant.create_time()))
        return child, descendant

    try:
        yield spawn
    finally:
        # Independent identity cleanup keeps a failing containment test local.
        for pid, create_time in descendant_identities:
            try:
                process = psutil.Process(pid)
                if process.create_time() == create_time:
                    process.kill()
                    process.wait(timeout=3)
            except psutil.NoSuchProcess:
                pass
        for child in children:
            if child.poll() is None:
                child.kill()
            child.communicate(timeout=3)


def test_root_exit_keeps_surviving_descendant_visible_until_job_termination(
    local_children,
):
    runtime_job_module = load_runtime_job_module()
    job = runtime_job_module.RuntimeJob()
    try:
        child, descendant = local_children(job)
        assert child.wait(timeout=3) == 0
        assert descendant.is_running()
        assert job.active_processes() > 0
        assert job.terminate(timeout=3.0) is True
        assert job.active_processes() == 0
        assert wait_until(lambda: not descendant.is_running())
    finally:
        job.close()


def test_closing_parent_handle_kills_root_and_descendant(runtime_job_module, local_children):
    job = runtime_job_module.RuntimeJob()
    try:
        child, descendant = local_children(job, "stay")
        assert job.active_processes() >= 2
        job.close()
        child.wait(timeout=3)
        assert child.poll() is not None
        assert wait_until(lambda: not descendant.is_running())
        job.close()
        with pytest.raises(OSError):
            job.active_processes()
        assert job.terminate(timeout=0.01) is False
    finally:
        job.close()


def test_jobs_are_unique_and_do_not_share_process_accounting(runtime_job_module, local_children):
    first, second = runtime_job_module.RuntimeJob(), runtime_job_module.RuntimeJob()
    try:
        assert first.name.startswith("Local\\AutoResearchSDK-")
        assert first.name != second.name
        child, descendant = local_children(first, "stay")
        assert first.active_processes() >= 2
        assert second.active_processes() == 0
        assert second.terminate(timeout=0.1) is True
        assert child.poll() is None and descendant.is_running()
    finally:
        first.close()
        second.close()


def test_missing_named_job_prevents_child_from_starting_descendants(runtime_job_module, tmp_path):
    receipt = tmp_path / "must-not-start.json"
    result = subprocess.run(
        [PYTHON, "-c", CHILD, f"Local\\AutoResearchSDK-{uuid.uuid4()}", str(receipt), "exit"],
        cwd=ROOT, stdin=subprocess.DEVNULL, capture_output=True, timeout=3, creationflags=0x08000000,
    )
    assert result.returncode != 0
    assert b"OSError" in result.stderr
    assert not receipt.exists()


@pytest.mark.parametrize("name", ["", "unrelated-job", "Local\\AutoResearchSDK-", "Local\\AutoResearchSDK-bad\x00name", None])
def test_malformed_names_are_rejected_before_assignment(runtime_job_module, name):
    # Never attach the pytest process to a real Job.
    with pytest.raises(ValueError):
        runtime_job_module.attach_runtime_job(name)


def test_termination_failures_cannot_confirm_exit(runtime_job_module, monkeypatch):
    job = runtime_job_module.RuntimeJob()
    try:
        monkeypatch.setattr(runtime_job_module.kernel, "TerminateJobObject", lambda *_: 0)
        assert job.terminate(timeout=0.01) is False
    finally:
        job.close()


def test_accounting_query_failure_raises_and_termination_fails_closed(runtime_job_module, monkeypatch):
    job = runtime_job_module.RuntimeJob()
    try:
        monkeypatch.setattr(runtime_job_module.kernel, "QueryInformationJobObject", lambda *_: 0)
        with pytest.raises(OSError):
            job.active_processes()
        assert job.terminate(timeout=0.01) is False
    finally:
        job.close()


def test_termination_is_bounded_until_zero_is_observed(runtime_job_module, monkeypatch):
    job = runtime_job_module.RuntimeJob()
    try:
        monkeypatch.setattr(job, "active_processes", lambda: 1)
        started = time.monotonic()
        assert job.terminate(timeout=0.03) is False
        assert time.monotonic() - started < 0.5
    finally:
        job.close()


def test_read_only_recovery_checks_job_members_and_definitive_absence(local_children):
    runtime_job_module = load_runtime_job_module()
    job = runtime_job_module.RuntimeJob()
    try:
        child, descendant = local_children(job, "stay")
        assert runtime_job_module.runtime_job_exited(job.name) is False
        assert child.poll() is None and descendant.is_running()
        job.close()
        child.wait(timeout=3)
        assert child.poll() is not None
        assert wait_until(lambda: not descendant.is_running())
        assert runtime_job_module.runtime_job_exited(job.name) is True
    finally:
        job.close()


def test_read_only_recovery_never_treats_access_denied_as_exit(runtime_job_module, monkeypatch):
    import ctypes

    def denied(*_):
        ctypes.set_last_error(5)
        return 0

    monkeypatch.setattr(runtime_job_module.kernel, "OpenJobObjectW", denied)
    assert runtime_job_module.runtime_job_exited(f"Local\\AutoResearchSDK-{uuid.uuid4()}") is False
    with pytest.raises(ValueError):
        runtime_job_module.runtime_job_exited("unrelated-job")
