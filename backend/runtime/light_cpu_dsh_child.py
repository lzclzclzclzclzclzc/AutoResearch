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
_REPO_ROOT = str(Path(__file__).resolve().parents[2])
_ADDED_REPO_ROOT = _REPO_ROOT not in sys.path
if _ADDED_REPO_ROOT:
    sys.path.insert(0, _REPO_ROOT)

from backend.runtime import processes, win_job


MAX_RESULT_JSON_BYTES = 4 * 1024 * 1024
_job_handle = None


def read_bounded_result_text(path: Path, max_bytes: int = MAX_RESULT_JSON_BYTES) -> str:
    """Read result.json text with a hard byte cap to prevent parent OOM."""
    size = path.stat().st_size
    if size > max_bytes:
        raise ValueError(f"result.json exceeds maximum allowed size ({size} > {max_bytes} bytes)")
    with path.open("rb") as stream:
        raw = stream.read(max_bytes + 1)
    if len(raw) > max_bytes:
        raise ValueError(f"result.json exceeds maximum allowed size (> {max_bytes} bytes)")
    return raw.decode("utf-8")


def _duplicate_query_handle(raw_handle: int) -> int:
    kernel, w = win_job.kernel, win_job.w
    current = kernel.GetCurrentProcess()
    kernel.DuplicateHandle.argtypes = [
        w.HANDLE, w.HANDLE, w.HANDLE,
        ctypes.POINTER(w.HANDLE), w.DWORD, w.BOOL, w.DWORD,
    ]
    kernel.DuplicateHandle.restype = w.BOOL
    query_handle = w.HANDLE()
    win_job.check_win32(
        kernel.DuplicateHandle(
            current,
            raw_handle,
            current,
            ctypes.byref(query_handle),
            win_job.JOB_OBJECT_QUERY,
            False,
            0,
        ),
        "duplicate read-only job handle",
    )
    return int(query_handle.value)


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

    job = win_job.create_job(
        kill_on_close=True,
        job_memory_bytes=memory_bytes,
        cpu_rate_percent=win_job.cpu_rate_percent_for_cores(cpu_cores),
        non_inheritable=True,
    )
    try:
        # Only trusted bootstrap code has executed. DSH already contains us in
        # its owning Job; assignment here creates the stricter nested quota Job.
        job.assign_current_process()
    except BaseException:
        job.close()
        raise
    # Closing this while we are alive would kill this process as well. Do not
    # register an atexit close or make the handle available to descendants.
    # Keep the full-access KILL_ON_JOB_CLOSE handle out of module globals so
    # child scripts cannot lift limits via SetInformationJobObject; expose only
    # a non-inheritable read-only (JOB_OBJECT_QUERY) duplicate for inspection.
    raw_handle = job.detach()
    _job_handle = _duplicate_query_handle(raw_handle)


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
        if _ADDED_REPO_ROOT and _REPO_ROOT in sys.path:
            sys.path.remove(_REPO_ROOT)
        # Reuse the existing child, including ordinary runpy semantics, evidence
        # loading, NumPy/pandas JSON encoding, and optional text result previews.
        script = workspace / "run_numeric.py"
        sys.argv = [str(script), spec["inputs_path"], spec["result_path"]]
        sys.path.insert(0, str(workspace))
        runpy.run_path(str(script), run_name="__main__")
        result_path = Path(spec["result_path"])
        if result_path.exists():
            read_bounded_result_text(result_path)
        return 0
    except Exception:
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
