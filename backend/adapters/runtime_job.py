"""Parent-owned Windows Jobs contain an SDK owner and every native descendant.

The SDK child joins before acknowledging readiness, closes its temporary handle,
and waits for the parent's start permission. Only the parent retains a handle, so
parent exit also kills the contained process tree. These APIs import safely on
POSIX but require Windows to create or inspect native Job objects.
"""
from __future__ import annotations

import errno
import math
import os
import re
import threading
import time
import uuid

from backend.runtime import win_job
from backend.runtime.win_job import kernel


_NAME_PATTERN = re.compile(
    r"Local\\AutoResearchSDK-[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\Z"
)
_JOB_OBJECT_ASSIGN_PROCESS = win_job.JOB_OBJECT_ASSIGN_PROCESS
_JOB_OBJECT_QUERY = win_job.JOB_OBJECT_QUERY
_KILL_ON_JOB_CLOSE = win_job.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
_ERROR_FILE_NOT_FOUND = win_job.ERROR_FILE_NOT_FOUND
_ERROR_ALREADY_EXISTS = win_job.ERROR_ALREADY_EXISTS


def _require_windows() -> None:
    if os.name != "nt":
        raise OSError(errno.ENOSYS, "SDK Windows Job containment is unsupported on this platform")
    win_job.require_windows("SDK Windows Job containment is unsupported on this platform")


def _validate_name(name: str) -> None:
    if not isinstance(name, str) or _NAME_PATTERN.fullmatch(name) is None:
        raise ValueError("Invalid SDK runtime Job name")


class RuntimeJob:
    """Own the only persistent Job handle; descendants cannot break away."""

    def __init__(self):
        self._handle_lock = threading.RLock()
        self._job: win_job.WinJobObject | None = None
        self._handle = None
        self.name = f"Local\\AutoResearchSDK-{uuid.uuid4()}"
        _require_windows()
        try:
            # Neither BREAKAWAY_OK nor SILENT_BREAKAWAY_OK is enabled.
            self._job = win_job.create_job(
                name=self.name,
                kill_on_close=True,
                exclusive=True,
                non_inheritable=True,
            )
        except OSError as error:
            if error.errno == _ERROR_ALREADY_EXISTS:
                raise OSError(_ERROR_ALREADY_EXISTS, "SDK runtime Job name is already in use") from error
            raise
        self._handle = self._job.handle

    def active_processes(self) -> int:
        """Return native membership accounting; unavailable evidence raises."""
        with self._handle_lock:
            if self._job is None:
                raise OSError(errno.EBADF, "SDK runtime Job handle is closed")
            return self._job.active_process_count()

    def terminate(self, timeout: float = 3.0) -> bool:
        """Terminate the Job and confirm zero members within the polling bound."""
        try:
            seconds = float(timeout)
        except (TypeError, ValueError):
            return False
        if not math.isfinite(seconds):
            return False
        with self._handle_lock:
            if self._job is None:
                return False
            deadline = time.monotonic() + max(0.0, seconds)
            try:
                self._job.terminate(exit_code=1, check=True)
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
            if self._job is not None:
                job = self._job
                self._job = None
                self._handle = None
                job.close(check=True)

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass


def attach_runtime_job(name: str) -> None:
    """Join from the disposable SDK child before any native runtime starts."""
    _validate_name(name)
    _require_windows()
    job = win_job.open_job(name, access=_JOB_OBJECT_ASSIGN_PROCESS)
    try:
        job.assign_current_process()
    finally:
        job.close(check=True)


def runtime_job_exited(name: str) -> bool:
    """Read membership for recovery; only zero or definitive absence proves exit."""
    _validate_name(name)
    _require_windows()
    try:
        job = win_job.open_job(name, access=_JOB_OBJECT_QUERY)
    except OSError as error:
        return error.errno == _ERROR_FILE_NOT_FOUND
    exited = False
    try:
        exited = not job.has_active_processes()
    except OSError:
        pass
    finally:
        try:
            job.close(check=True)
        except OSError:
            exited = False
    return exited
