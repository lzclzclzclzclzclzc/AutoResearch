"""Run a light calculation in the Python process created by DSH.

The Windows bootstrap assigns itself to a nested Job before loading calculation
code. Its non-inheritable KILL_ON_JOB_CLOSE handle deliberately stays open until
process teardown, which also removes descendants after ordinary or abrupt exit.
DSH remains the process owner and handles cancellation while code is running.

POSIX is a development backend: retain DSH's session/scope ownership, restrict
CPU affinity where available and inherit a per-process address-space limit.
RLIMIT_AS is not an aggregate process-tree memory quota; DSH owns tree cleanup.
"""
from __future__ import annotations

import ctypes
import json
import math
import os
import runpy
import sys
import time
import traceback
from pathlib import Path

# DSH starts this file with the calculation workspace as its current directory.
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from backend.runtime import processes


_job_handle = None


def apply_limits(cpu_cores: int, memory_bytes: int) -> None:
    """Apply limits to this interpreter, without creating another process."""
    global _job_handle
    if cpu_cores != 1 or memory_bytes != 512 * 1024 * 1024:
        raise ValueError("Light CPU requires one core and 512 MiB memory")
    if os.name != "nt":
        import resource
        _, hard = resource.getrlimit(resource.RLIMIT_AS)
        limit = memory_bytes if hard == resource.RLIM_INFINITY else min(memory_bytes, hard)
        resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
        if hasattr(os, "sched_getaffinity") and hasattr(os, "sched_setaffinity"):
            os.sched_setaffinity(0, {min(os.sched_getaffinity(0))})
        return

    kernel, w = processes.kernel, processes.w
    kernel.GetCurrentProcess.argtypes = []
    kernel.GetCurrentProcess.restype = w.HANDLE
    kernel.AssignProcessToJobObject.argtypes = [w.HANDLE, w.HANDLE]
    kernel.AssignProcessToJobObject.restype = w.BOOL
    kernel.SetHandleInformation.argtypes = [w.HANDLE, w.DWORD, w.DWORD]
    kernel.SetHandleInformation.restype = w.BOOL
    check = processes._check
    job = check(kernel.CreateJobObjectW(None, None), "light CPU Job creation")
    try:
        check(kernel.SetHandleInformation(job, 1, 0), "non-inheritable light CPU Job handle")
        limits = processes.EXTENDED_LIMIT()
        limits.BasicLimitInformation.LimitFlags = 0x2000 | 0x200
        limits.JobMemoryLimit = memory_bytes
        check(kernel.SetInformationJobObject(job, 9, ctypes.byref(limits), ctypes.sizeof(limits)),
            "light CPU aggregate memory limit")
        rate = processes.CPU_RATE(1 | 4, max(1, min(10000, int(10000 / (os.cpu_count() or 1)))))
        check(kernel.SetInformationJobObject(job, 15, ctypes.byref(rate), ctypes.sizeof(rate)),
            "light CPU hard CPU limit")
        # Only trusted bootstrap code has executed. DSH already contains us in
        # its owning Job; assignment here creates the stricter nested quota Job.
        check(kernel.AssignProcessToJobObject(job, kernel.GetCurrentProcess()),
            "light CPU nested Job assignment")
    except BaseException:
        kernel.CloseHandle(job)
        raise
    # Closing this while we are alive would kill this process as well. Do not
    # register an atexit close or make the handle available to descendants.
    _job_handle = job


def _redirect_logging(workspace: Path) -> None:
    for stream in (sys.stdout, sys.stderr):
        stream.flush()
    with (workspace / "stdout.log").open("ab", buffering=0) as log:
        os.dup2(log.fileno(), 1)
        os.dup2(log.fileno(), 2)
    for stream in (sys.stdout, sys.stderr):
        stream.reconfigure(encoding="utf-8", errors="backslashreplace", write_through=True)
    if os.name == "nt":
        import msvcrt
        kernel, w = processes.kernel, processes.w
        kernel.SetStdHandle.argtypes = [w.DWORD, w.HANDLE]
        kernel.SetStdHandle.restype = w.BOOL
        processes._check(kernel.SetStdHandle(w.DWORD(-11), msvcrt.get_osfhandle(1)), "stdout log handle")
        processes._check(kernel.SetStdHandle(w.DWORD(-12), msvcrt.get_osfhandle(2)), "stderr log handle")


def _write_durable(path: Path, value: dict, *, exclusive: bool = False) -> None:
    target = path if exclusive else path.with_name(f"{path.name}.{os.getpid()}.pending")
    with target.open("x" if exclusive else "w", encoding="utf-8") as stream:
        json.dump(value, stream)
        stream.flush()
        os.fsync(stream.fileno())
    if not exclusive:
        target.replace(path)


def _workspace_path(spec: dict, key: str, workspace: Path, filename: str) -> Path:
    path = Path(spec[key]).resolve()
    if path != workspace / filename:
        raise ValueError(f"Invalid workspace path for {key}")
    return path


def _wait_for_gate(spec: dict) -> None:
    token = spec["launch_token"]
    deadline = float(spec["deadline_at"])
    if not math.isfinite(deadline):
        raise ValueError("Invalid project deadline")
    while True:
        if time.time() >= deadline:
            raise RuntimeError("Project deadline expired before calculation launch")
        if not processes.identity_alive(spec["parent_pid"], spec["parent_create_time"]):
            raise RuntimeError("Parent execution exited before calculation launch")
        cancel = Path(spec["cancel_path"])
        if cancel.exists():
            cancellation = json.loads(cancel.read_text(encoding="utf-8"))
            if cancellation.get("launch_token") != token:
                raise RuntimeError("Cancellation marker does not match this launch")
            raise RuntimeError("Calculation cancelled before launch")
        gate = Path(spec["gate_path"])
        if gate.exists():
            if json.loads(gate.read_text(encoding="utf-8")).get("launch_token") != token:
                raise RuntimeError("Launch gate does not match this launch")
            return
        time.sleep(min(.05, max(0, deadline - time.time())))


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 1:
        print("Usage: light_cpu_dsh_child.py <workspace/dsh-context.json>", file=sys.stderr)
        return 2
    spec_path = Path(args[0]).resolve()
    workspace = spec_path.parent
    try:
        # Set up logging even when JSON validation or quota setup fails.
        _redirect_logging(workspace)
        spec = json.loads(spec_path.read_text(encoding="utf-8"))
        token = spec.get("launch_token")
        if not isinstance(token, str) or not token:
            raise ValueError("Missing calculation launch token")
        for key, filename in {
            "inputs_path": "inputs.json", "result_path": "result.json",
            "identity_path": "bootstrap.receipt.json", "gate_path": "launch-gate.json",
            "cancel_path": "cancel.json", "claim_path": "bootstrap.claim",
        }.items():
            spec[key] = str(_workspace_path(spec, key, workspace, filename))
        _write_durable(Path(spec["claim_path"]), {"launch_token": token}, exclusive=True)
        apply_limits(spec["cpu_cores"], spec["memory_bytes"])
        pid = os.getpid()
        created = processes.process_identity(pid)
        if created is None:
            raise RuntimeError("Could not establish bootstrap process identity")
        _write_durable(Path(spec["identity_path"]), {"pid": pid, "create_time": created, "launch_token": token})
        _wait_for_gate(spec)
        os.chdir(workspace)
        # Reuse the existing child, including ordinary runpy semantics, evidence
        # loading, NumPy/pandas JSON encoding, and optional text result previews.
        script = workspace / "run_numeric.py"
        sys.argv = [str(script), spec["inputs_path"], spec["result_path"]]
        sys.path.insert(0, str(workspace))
        runpy.run_path(str(script), run_name="__main__")
        return 0
    except Exception:
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
