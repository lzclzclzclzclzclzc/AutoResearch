"""Behavior checks for the actual DSH-launched Python entry point."""
import json
import os
import shutil
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import psutil
import pytest

from backend.runtime.processes import sanitized_environment


ROOT = Path(__file__).resolve().parents[2]
BOOTSTRAP = ROOT / "backend/runtime/light_cpu_dsh_child.py"


def prepare(tmp_path, code, **overrides):
    inputs = tmp_path / "inputs.json"
    inputs.write_text(json.dumps({"evidence": {}, "workspace_dir": str(tmp_path), "data_dir": None}), encoding="utf-8")
    (tmp_path / "analysis.py").write_text(code, encoding="utf-8")
    shutil.copyfile(ROOT / "backend/runtime/light_cpu_child.py", tmp_path / "run_numeric.py")
    spec = {
        "execution_id": "light-test", "launch_token": "test-launch",
        "deadline_at": time.time() + 15, "parent_pid": os.getpid(),
        "parent_create_time": psutil.Process().create_time(),
        "memory_bytes": 536870912, "cpu_cores": 1,
        "inputs_path": str(inputs), "result_path": str(tmp_path / "result.json"),
        "identity_path": str(tmp_path / "bootstrap.receipt.json"),
        "gate_path": str(tmp_path / "launch-gate.json"),
        "cancel_path": str(tmp_path / "cancel.json"),
        "claim_path": str(tmp_path / "bootstrap.claim"),
    }
    spec.update(overrides)
    path = tmp_path / "dsh-context.json"
    path.write_text(json.dumps(spec), encoding="utf-8")
    return path


@pytest.fixture
def launch():
    running = []

    def spawn(spec, *, command=None):
        environment = sanitized_environment({"OPENBLAS_NUM_THREADS": "1", "OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1"})
        environment["TMP"] = environment["TEMP"] = str(spec.parent)
        process = subprocess.Popen(command or [sys.executable, str(BOOTSTRAP), str(spec)],
            cwd=spec.parent, env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        running.append(process)
        return process

    yield spawn
    for process in running:
        if process.poll() is None:
            for child in psutil.Process(process.pid).children(recursive=True):
                try:
                    child.kill()
                except psutil.NoSuchProcess:
                    pass
            process.kill()
        process.communicate(timeout=5)


def receipt(process, workspace):
    path = workspace / "bootstrap.receipt.json"
    until = time.monotonic() + 6
    while not path.exists() and process.poll() is None and time.monotonic() < until:
        time.sleep(.02)
    details = (workspace / "stdout.log").read_text(encoding="utf-8") if (workspace / "stdout.log").exists() else ""
    assert path.exists(), f"Bootstrap never published a receipt: exit={process.poll()}, log={details}"
    return json.loads(path.read_text(encoding="utf-8"))


def open_gate(workspace, token="test-launch"):
    temporary = workspace / "gate.pending"
    temporary.write_text(json.dumps({"launch_token": token}), encoding="utf-8")
    temporary.replace(workspace / "launch-gate.json")


def test_user_code_waits_for_gate_and_runs_with_current_python_and_logs(tmp_path, launch, monkeypatch):
    monkeypatch.setenv("MY_TEST_SECRET", "must-not-reach-calculation")
    spec = prepare(tmp_path, "import os, sys\nfrom pathlib import Path\nPath('ran').write_text('yes')\nprint('ordinary Python output')\nresult = {'pid': os.getpid(), 'python': sys.executable, 'cwd': os.getcwd(), 'secret': os.getenv('MY_TEST_SECRET'), 'threads': os.getenv('OPENBLAS_NUM_THREADS')}\n")
    process = launch(spec)
    identity = receipt(process, tmp_path)
    # Windows venv python.exe may be a redirector whose child is the actual
    # interpreter. The receipt and calculation must identify that same process.
    owned_pids = {process.pid, *(child.pid for child in psutil.Process(process.pid).children(recursive=True))}
    assert identity["pid"] in owned_pids
    assert identity["create_time"] == pytest.approx(psutil.Process(identity["pid"]).create_time(), abs=.02)
    assert identity["launch_token"] == "test-launch"
    time.sleep(.15)
    assert process.poll() is None
    assert not (tmp_path / "ran").exists()
    open_gate(tmp_path)
    assert process.wait(timeout=6) == 0
    result = json.loads((tmp_path / "result.json").read_text())["result"]
    assert result == {"pid": identity["pid"], "python": sys.executable, "cwd": str(tmp_path), "secret": None, "threads": "1"}
    assert "ordinary Python output" in (tmp_path / "stdout.log").read_text()


def test_duplicate_bootstrap_cannot_replace_receipt_or_run_twice(tmp_path, launch):
    spec = prepare(tmp_path, "from pathlib import Path\nwith Path('runs').open('a') as stream: stream.write('run\\n')\nresult = 1\n")
    first = launch(spec)
    identity = receipt(first, tmp_path)
    second = launch(spec)
    assert second.wait(timeout=6) != 0
    assert json.loads((tmp_path / "bootstrap.receipt.json").read_text()) == identity
    assert not (tmp_path / "runs").exists()
    open_gate(tmp_path)
    assert first.wait(timeout=6) == 0
    assert (tmp_path / "runs").read_text() == "run\n"


@pytest.mark.parametrize("condition", ["cancel", "expired", "dead_parent", "wrong_gate"])
def test_launch_conditions_fail_closed_before_user_code(tmp_path, launch, condition):
    options = {"deadline_at": time.time() + .6} if condition == "expired" else {}
    if condition == "dead_parent":
        options["parent_create_time"] = 1.0
    spec = prepare(tmp_path, "from pathlib import Path\nPath('ran').touch()\nresult = 1\n", **options)
    process = launch(spec)
    if condition in {"cancel", "wrong_gate"}:
        receipt(process, tmp_path)
        if condition == "cancel":
            (tmp_path / "cancel.json").write_text(json.dumps({"launch_token": "test-launch", "reason": "test cancellation"}))
        else:
            open_gate(tmp_path, "different-launch")
    assert process.wait(timeout=6) != 0
    assert not (tmp_path / "ran").exists()
    assert not (tmp_path / "result.json").exists()
    assert (tmp_path / "stdout.log").read_text(encoding="utf-8")


def test_quota_setup_failure_is_logged_and_never_runs_code(tmp_path, launch):
    spec = prepare(tmp_path, "from pathlib import Path\nPath('ran').touch()\n")
    open_gate(tmp_path)
    driver = (f"import sys; sys.path.insert(0, {str(ROOT)!r}); "
        "from backend.runtime import light_cpu_dsh_child as child; "
        "child.apply_limits = lambda *args: (_ for _ in ()).throw(OSError('quota setup denied')); "
        f"raise SystemExit(child.main([{str(spec)!r}]))")
    process = launch(spec, command=[sys.executable, "-c", driver])
    assert process.wait(timeout=6) != 0
    assert not (tmp_path / "ran").exists()
    assert not (tmp_path / "bootstrap.receipt.json").exists()
    assert "quota setup denied" in (tmp_path / "stdout.log").read_text(encoding="utf-8")


def test_regular_python_exception_is_logged(tmp_path, launch):
    spec = prepare(tmp_path, "print('before failure')\nraise RuntimeError('calculation failed')\n")
    open_gate(tmp_path)
    process = launch(spec)
    assert process.wait(timeout=6) != 0
    log = (tmp_path / "stdout.log").read_text(encoding="utf-8")
    assert "before failure" in log and "calculation failed" in log


def test_non_json_result_keeps_existing_text_preview(tmp_path, launch):
    spec = prepare(tmp_path, "result = {1, 2}\n")
    open_gate(tmp_path)
    process = launch(spec)
    assert process.wait(timeout=6) == 0
    assert (tmp_path / "result.txt").read_text() == "{1, 2}"
    assert not (tmp_path / "result.json").exists()


@pytest.mark.skipif(os.name != "nt", reason="Windows Job contract")
def test_windows_job_has_aggregate_memory_cpu_cap_and_noninheritable_handle(tmp_path, launch):
    code = textwrap.dedent("""
        import ctypes
        from backend.runtime import light_cpu_dsh_child as bootstrap, processes
        kernel, w = processes.kernel, processes.w
        limits, rate = processes.EXTENDED_LIMIT(), processes.CPU_RATE()
        processes._check(kernel.QueryInformationJobObject(bootstrap._job_handle, 9, ctypes.byref(limits), ctypes.sizeof(limits), None), 'test memory query')
        processes._check(kernel.QueryInformationJobObject(bootstrap._job_handle, 15, ctypes.byref(rate), ctypes.sizeof(rate), None), 'test CPU query')
        kernel.GetHandleInformation.argtypes = [w.HANDLE, ctypes.POINTER(w.DWORD)]
        kernel.GetHandleInformation.restype = w.BOOL
        flags = w.DWORD()
        processes._check(kernel.GetHandleInformation(bootstrap._job_handle, ctypes.byref(flags)), 'test handle query')
        result = {'limit_flags': limits.BasicLimitInformation.LimitFlags, 'memory': limits.JobMemoryLimit, 'cpu_flags': rate.ControlFlags, 'cpu_rate': rate.CpuRate, 'handle_flags': flags.value}
    """)
    spec = prepare(tmp_path, code)
    open_gate(tmp_path)
    driver = (f"import sys; sys.path.insert(0, {str(ROOT)!r}); "
        "from backend.runtime import light_cpu_dsh_child as child; "
        f"raise SystemExit(child.main([{str(spec)!r}]))")
    process = launch(spec, command=[sys.executable, "-c", driver])
    assert process.wait(timeout=6) == 0
    result = json.loads((tmp_path / "result.json").read_text())["result"]
    assert result["limit_flags"] & 0x2200 == 0x2200
    assert result["memory"] == 536870912
    assert result["cpu_flags"] == 5
    assert result["cpu_rate"] == max(1, int(10000 / os.cpu_count()))
    assert result["handle_flags"] & 1 == 0


@pytest.mark.skipif(os.name != "nt", reason="Windows aggregate Job memory contract")
def test_windows_memory_is_shared_across_descendants_and_exit_removes_them(tmp_path, launch):
    allocation = 300 * 1024 * 1024
    holder = f"import os,time; from pathlib import Path; buffer=bytearray({allocation}); Path('allocated').write_text(str(os.getpid())); time.sleep(30)"
    contender = f"try:\n    buffer=bytearray({allocation})\n    print('unbounded')\nexcept MemoryError:\n    print('bounded')\n"
    code = ("import subprocess, sys, time\nfrom pathlib import Path\n"
        f"holder = subprocess.Popen([sys.executable, '-c', {holder!r}])\n"
        "deadline = time.monotonic() + 5\n"
        "while not Path('allocated').exists() and time.monotonic() < deadline: time.sleep(.02)\n"
        "assert Path('allocated').exists(), 'allocation holder did not start'\n"
        f"outcome = subprocess.check_output([sys.executable, '-c', {contender!r}], text=True, timeout=5).strip()\n"
        "result = {'outcome': outcome, 'holder': int(Path('allocated').read_text()), 'launcher': holder.pid}\n")
    spec = prepare(tmp_path, code)
    open_gate(tmp_path)
    process = launch(spec)
    assert process.wait(timeout=12) == 0
    result = json.loads((tmp_path / "result.json").read_text())["result"]
    assert result["outcome"] == "bounded"
    deadline = time.monotonic() + 3
    while any(psutil.pid_exists(pid) for pid in (result["holder"], result["launcher"])) and time.monotonic() < deadline:
        time.sleep(.02)
    assert not psutil.pid_exists(result["holder"])
    assert not psutil.pid_exists(result["launcher"])


@pytest.mark.skipif(os.name != "nt", reason="Windows Job process-exit contract")
def test_abrupt_bootstrap_exit_closes_job_and_removes_descendant(tmp_path, launch):
    sleeper = "import os,time; from pathlib import Path; Path('descendant').write_text(str(os.getpid())); time.sleep(30)"
    code = ("import os, subprocess, sys, time\nfrom pathlib import Path\n"
        f"subprocess.Popen([sys.executable, '-c', {sleeper!r}])\n"
        "deadline = time.monotonic() + 5\n"
        "while not Path('descendant').exists() and time.monotonic() < deadline: time.sleep(.02)\n"
        "assert Path('descendant').exists()\nos._exit(17)\n")
    spec = prepare(tmp_path, code)
    open_gate(tmp_path)
    process = launch(spec)
    assert process.wait(timeout=10) == 17
    descendant = int((tmp_path / "descendant").read_text())
    deadline = time.monotonic() + 3
    while psutil.pid_exists(descendant) and time.monotonic() < deadline:
        time.sleep(.02)
    assert not psutil.pid_exists(descendant)


@pytest.mark.skipif(os.name != "nt", reason="Windows nested Job contract")
def test_bootstrap_accepts_an_existing_owner_job(tmp_path):
    from backend.runtime.processes import ManagedProcess
    spec = prepare(tmp_path, "result = 64\n")
    open_gate(tmp_path)
    owner = ManagedProcess([sys.executable, str(BOOTSTRAP), str(spec)], tmp_path,
        tmp_path / "owner.log", sanitized_environment())
    try:
        owner.resume()
        deadline = time.monotonic() + 6
        while owner.poll() is None and time.monotonic() < deadline:
            time.sleep(.02)
        assert owner.poll() == 0
        assert json.loads((tmp_path / "result.json").read_text()) == {"result": 64}
    finally:
        owner.terminate()
        owner.close()
