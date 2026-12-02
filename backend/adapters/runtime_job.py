"""Parent-owned Windows Jobs contain an SDK owner and every native descendant.

The SDK child joins before acknowledging readiness, closes its temporary handle,
and waits for the parent's start permission. Only the parent retains a handle, so
parent exit also kills the contained process tree. These APIs import safely on
POSIX but require Windows to create or inspect native Job objects.
"""
from __future__ import annotations

import ctypes
import errno
import math
import os
import re
import threading
import time
import uuid


if os.name == "nt":
    from backend.runtime.processes import BASIC_ACCOUNTING, EXTENDED_LIMIT, _check, kernel, w

    kernel.OpenJobObjectW.argtypes = [w.DWORD, w.BOOL, w.LPCWSTR]
    kernel.OpenJobObjectW.restype = w.HANDLE
    kernel.AssignProcessToJobObject.argtypes = [w.HANDLE, w.HANDLE]
    kernel.AssignProcessToJobObject.restype = w.BOOL
    kernel.GetCurrentProcess.argtypes = []
    kernel.GetCurrentProcess.restype = w.HANDLE


_NAME_PATTERN = re.compile(
    r"Local\\AutoResearchSDK-[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\Z"
)
_JOB_OBJECT_ASSIGN_PROCESS = 0x0001
_JOB_OBJECT_QUERY = 0x0004
_KILL_ON_JOB_CLOSE = 0x2000
_ERROR_FILE_NOT_FOUND = 2
_ERROR_ALREADY_EXISTS = 183


def _require_windows() -> None:
    if os.name != "nt":
        raise OSError(errno.ENOSYS, "SDK Windows Job containment is unsupported on this platform")


def _validate_name(name: str) -> None:
    if not isinstance(name, str) or _NAME_PATTERN.fullmatch(name) is None:
        raise ValueError("Invalid SDK runtime Job name")


def _active_processes(handle) -> int:
    if not handle:
        raise OSError(errno.EBADF, "SDK runtime Job handle is closed")
    accounting = BASIC_ACCOUNTING()
    _check(kernel.QueryInformationJobObject(
        handle, 1, ctypes.byref(accounting), ctypes.sizeof(accounting), None,
    ), "Query SDK Job accounting")
    return int(accounting.ActiveProcesses)


class RuntimeJob:
    """Own the only persistent Job handle; descendants cannot break away."""

    def __init__(self):
        self._handle_lock = threading.RLock()
        self._handle = None
        self.name = f"Local\\AutoResearchSDK-{uuid.uuid4()}"
        _require_windows()
        ctypes.set_last_error(0)
        handle = _check(kernel.CreateJobObjectW(None, self.name), "Create SDK Job")
        if ctypes.get_last_error() == _ERROR_ALREADY_EXISTS:
            kernel.CloseHandle(handle)
            raise OSError(_ERROR_ALREADY_EXISTS, "SDK runtime Job name is already in use")
        self._handle = handle
        try:
            limits = EXTENDED_LIMIT()
            # Neither BREAKAWAY_OK nor SILENT_BREAKAWAY_OK is enabled.
            limits.BasicLimitInformation.LimitFlags = _KILL_ON_JOB_CLOSE
            _check(kernel.SetInformationJobObject(
                handle, 9, ctypes.byref(limits), ctypes.sizeof(limits),
            ), "Set SDK Job kill-on-close limits")
        except BaseException:
            self.close()
            raise

    def active_processes(self) -> int:
        """Return native membership accounting; unavailable evidence raises."""
        with self._handle_lock:
            return _active_processes(self._handle)

    def terminate(self, timeout: float = 3.0) -> bool:
        """Terminate the Job and confirm zero members within the polling bound."""
        try:
            seconds = float(timeout)
        except (TypeError, ValueError):
            return False
        if not math.isfinite(seconds):
            return False
        with self._handle_lock:
            if not self._handle:
                return False
            deadline = time.monotonic() + max(0.0, seconds)
            try:
                _check(kernel.TerminateJobObject(self._handle, 1), "Terminate SDK Job")
                while True:
                    if self.active_processes() == 0:
                        return True
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return False
                    time.sleep(min(0.01, remaining))
            except OSError:
                return False

    def close(self) -> None:
        """Close the parent handle once; Windows kills remaining Job members."""
        with self._handle_lock:
            if self._handle:
                _check(kernel.CloseHandle(self._handle), "Close SDK Job")
                self._handle = None

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass


def attach_runtime_job(name: str) -> None:
    """Join from the disposable SDK child before any native runtime starts."""
    _validate_name(name)
    _require_windows()
    handle = _check(kernel.OpenJobObjectW(
        _JOB_OBJECT_ASSIGN_PROCESS, False, name,
    ), "Open SDK Job for assignment")
    try:
        _check(kernel.AssignProcessToJobObject(
            handle, kernel.GetCurrentProcess(),
        ), "Assign SDK child to parent Job")
    finally:
        _check(kernel.CloseHandle(handle), "Close SDK child Job handle")


def runtime_job_exited(name: str) -> bool:
    """Read membership for recovery; only zero or definitive absence proves exit."""
    _validate_name(name)
    _require_windows()
    ctypes.set_last_error(0)
    handle = kernel.OpenJobObjectW(_JOB_OBJECT_QUERY, False, name)
    if not handle:
        return ctypes.get_last_error() == _ERROR_FILE_NOT_FOUND
    exited = False
    try:
        exited = _active_processes(handle) == 0
    except OSError:
        pass
    finally:
        if not kernel.CloseHandle(handle):
            exited = False
    return exited
