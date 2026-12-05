"""Canonical Windows Job Object containment, limits, accounting, and IOCP monitoring.

Importing this module is safe on POSIX platforms; runtime calls that require
Win32 Job APIs fail closed with OSError(errno.ENOSYS, ...).
"""
from __future__ import annotations

import ctypes
import errno
import math
import os
import threading
import time
from types import SimpleNamespace
from typing import Any

# Job object limit flags (JOBOBJECT_BASIC_LIMIT_INFORMATION.LimitFlags)
JOB_OBJECT_LIMIT_WORKINGSET = 0x00000001
JOB_OBJECT_LIMIT_PROCESS_TIME = 0x00000002
JOB_OBJECT_LIMIT_JOB_TIME = 0x00000004
JOB_OBJECT_LIMIT_ACTIVE_PROCESS = 0x00000008
JOB_OBJECT_LIMIT_AFFINITY = 0x00000010
JOB_OBJECT_LIMIT_PRIORITY_CLASS = 0x00000020
JOB_OBJECT_LIMIT_PRESERVE_JOB_TIME = 0x00000040
JOB_OBJECT_LIMIT_SCHEDULING_CLASS = 0x00000080
JOB_OBJECT_LIMIT_PROCESS_MEMORY = 0x00000100
JOB_OBJECT_LIMIT_JOB_MEMORY = 0x00000200
JOB_OBJECT_LIMIT_DIE_ON_UNHANDLED_EXCEPTION = 0x00000400
JOB_OBJECT_LIMIT_BREAKAWAY_OK = 0x00000800
JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK = 0x00001000
JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x00002000

# Job object CPU rate control flags (JOBOBJECT_CPU_RATE_CONTROL_INFORMATION.ControlFlags)
JOB_OBJECT_CPU_RATE_CONTROL_ENABLE = 0x00000001
JOB_OBJECT_CPU_RATE_CONTROL_WEIGHT_BASED = 0x00000002
JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP = 0x00000004
JOB_OBJECT_CPU_RATE_CONTROL_NOTIFY = 0x00000008

# JOBOBJECTINFOCLASS values
JobObjectBasicAccountingInformation = 1
JobObjectBasicLimitInformation = 2
JobObjectAssociateCompletionPortInformation = 7
JobObjectExtendedLimitInformation = 9
JobObjectCpuRateControlInformation = 15

# Job IOCP notification message identifiers (dwNumberOfBytesTransferred)
JOB_OBJECT_MSG_END_OF_JOB_TIME = 1
JOB_OBJECT_MSG_END_OF_PROCESS_TIME = 2
JOB_OBJECT_MSG_ACTIVE_PROCESS_LIMIT = 3
JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO = 4
JOB_OBJECT_MSG_NEW_PROCESS = 6
JOB_OBJECT_MSG_EXIT_PROCESS = 7
JOB_OBJECT_MSG_ABNORMAL_EXIT_PROCESS = 8
JOB_OBJECT_MSG_PROCESS_MEMORY_LIMIT = 9
JOB_OBJECT_MSG_JOB_MEMORY_LIMIT = 10

# Job object access rights for OpenJobObjectW
JOB_OBJECT_ASSIGN_PROCESS = 0x0001
JOB_OBJECT_SET_ATTRIBUTES = 0x0002
JOB_OBJECT_QUERY = 0x0004
JOB_OBJECT_TERMINATE = 0x0008
JOB_OBJECT_ALL_ACCESS = 0x001F001F

# Handle / Win32 error constants
HANDLE_FLAG_INHERIT = 0x00000001
ERROR_FILE_NOT_FOUND = 2
ERROR_ALREADY_EXISTS = 183
INVALID_HANDLE_VALUE = ctypes.c_void_p(-1).value
JOB_IOCP_DEFAULT_KEY = 1

SIZE_T = ctypes.c_size_t
ULONG_PTR = ctypes.c_size_t

if os.name == "nt":
    from ctypes import wintypes as w

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
else:
    w = SimpleNamespace(
        BOOL=ctypes.c_long,
        BYTE=ctypes.c_byte,
        DWORD=ctypes.c_ulong,
        HANDLE=ctypes.c_void_p,
        LPCWSTR=ctypes.c_wchar_p,
        LPVOID=ctypes.c_void_p,
        LPWSTR=ctypes.c_wchar_p,
        UINT=ctypes.c_uint,
        WORD=ctypes.c_ushort,
    )
    kernel = None


class SECURITY_ATTRIBUTES(ctypes.Structure):
    """Win32 SECURITY_ATTRIBUTES structure."""

    _fields_ = [
        ("nLength", w.DWORD),
        ("lpSecurityDescriptor", w.LPVOID),
        ("bInheritHandle", w.BOOL),
    ]


class IO_COUNTERS(ctypes.Structure):
    """Win32 IO_COUNTERS structure."""

    _fields_ = [
        ("ReadOperationCount", ctypes.c_uint64),
        ("WriteOperationCount", ctypes.c_uint64),
        ("OtherOperationCount", ctypes.c_uint64),
        ("ReadTransferCount", ctypes.c_uint64),
        ("WriteTransferCount", ctypes.c_uint64),
        ("OtherTransferCount", ctypes.c_uint64),
    ]


class JOBOBJECT_BASIC_LIMIT_INFORMATION(ctypes.Structure):
    """Win32 JOBOBJECT_BASIC_LIMIT_INFORMATION structure."""

    _fields_ = [
        ("PerProcessUserTimeLimit", ctypes.c_int64),
        ("PerJobUserTimeLimit", ctypes.c_int64),
        ("LimitFlags", w.DWORD),
        ("MinimumWorkingSetSize", SIZE_T),
        ("MaximumWorkingSetSize", SIZE_T),
        ("ActiveProcessLimit", w.DWORD),
        ("Affinity", ULONG_PTR),
        ("PriorityClass", w.DWORD),
        ("SchedulingClass", w.DWORD),
    ]


class JOBOBJECT_EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
    """Win32 JOBOBJECT_EXTENDED_LIMIT_INFORMATION structure."""

    _fields_ = [
        ("BasicLimitInformation", JOBOBJECT_BASIC_LIMIT_INFORMATION),
        ("IoInfo", IO_COUNTERS),
        ("ProcessMemoryLimit", SIZE_T),
        ("JobMemoryLimit", SIZE_T),
        ("PeakProcessMemoryUsed", SIZE_T),
        ("PeakJobMemoryUsed", SIZE_T),
    ]


class JOBOBJECT_CPU_RATE_CONTROL_INFORMATION(ctypes.Structure):
    """Win32 JOBOBJECT_CPU_RATE_CONTROL_INFORMATION structure."""

    _fields_ = [
        ("ControlFlags", w.DWORD),
        ("CpuRate", w.DWORD),
    ]


class JOBOBJECT_BASIC_ACCOUNTING_INFORMATION(ctypes.Structure):
    """Win32 JOBOBJECT_BASIC_ACCOUNTING_INFORMATION structure."""

    _fields_ = [
        ("TotalUserTime", ctypes.c_int64),
        ("TotalKernelTime", ctypes.c_int64),
        ("PeriodUserTime", ctypes.c_int64),
        ("PeriodKernelTime", ctypes.c_int64),
        ("PageFaults", w.DWORD),
        ("TotalProcesses", w.DWORD),
        ("ActiveProcesses", w.DWORD),
        ("TerminatedProcesses", w.DWORD),
    ]


class JOBOBJECT_ASSOCIATE_COMPLETION_PORT(ctypes.Structure):
    """Win32 JOBOBJECT_ASSOCIATE_COMPLETION_PORT structure."""

    _fields_ = [
        ("CompletionKey", w.LPVOID),
        ("CompletionPort", w.HANDLE),
    ]


class OVERLAPPED(ctypes.Structure):
    """Win32 OVERLAPPED structure."""

    _fields_ = [
        ("Internal", ULONG_PTR),
        ("InternalHigh", ULONG_PTR),
        ("Offset", w.DWORD),
        ("OffsetHigh", w.DWORD),
        ("hEvent", w.HANDLE),
    ]


if os.name == "nt" and kernel is not None:
    kernel.CreateJobObjectW.argtypes = [ctypes.POINTER(SECURITY_ATTRIBUTES), w.LPCWSTR]
    kernel.CreateJobObjectW.restype = w.HANDLE
    kernel.OpenJobObjectW.argtypes = [w.DWORD, w.BOOL, w.LPCWSTR]
    kernel.OpenJobObjectW.restype = w.HANDLE
    kernel.AssignProcessToJobObject.argtypes = [w.HANDLE, w.HANDLE]
    kernel.AssignProcessToJobObject.restype = w.BOOL
    kernel.SetInformationJobObject.argtypes = [w.HANDLE, ctypes.c_int, w.LPVOID, w.DWORD]
    kernel.SetInformationJobObject.restype = w.BOOL
    kernel.QueryInformationJobObject.argtypes = [
        w.HANDLE,
        ctypes.c_int,
        w.LPVOID,
        w.DWORD,
        ctypes.POINTER(w.DWORD),
    ]
    kernel.QueryInformationJobObject.restype = w.BOOL
    kernel.TerminateJobObject.argtypes = [w.HANDLE, w.UINT]
    kernel.TerminateJobObject.restype = w.BOOL
    kernel.IsProcessInJob.argtypes = [w.HANDLE, w.HANDLE, ctypes.POINTER(w.BOOL)]
    kernel.IsProcessInJob.restype = w.BOOL
    kernel.CreateIoCompletionPort.argtypes = [w.HANDLE, w.HANDLE, ULONG_PTR, w.DWORD]
    kernel.CreateIoCompletionPort.restype = w.HANDLE
    kernel.GetQueuedCompletionStatus.argtypes = [
        w.HANDLE,
        ctypes.POINTER(w.DWORD),
        ctypes.POINTER(ULONG_PTR),
        ctypes.POINTER(w.LPVOID),
        w.DWORD,
    ]
    kernel.GetQueuedCompletionStatus.restype = w.BOOL
    kernel.CloseHandle.argtypes = [w.HANDLE]
    kernel.CloseHandle.restype = w.BOOL
    kernel.SetHandleInformation.argtypes = [w.HANDLE, w.DWORD, w.DWORD]
    kernel.SetHandleInformation.restype = w.BOOL
    kernel.GetHandleInformation.argtypes = [w.HANDLE, ctypes.POINTER(w.DWORD)]
    kernel.GetHandleInformation.restype = w.BOOL
    kernel.GetCurrentProcess.argtypes = []
    kernel.GetCurrentProcess.restype = w.HANDLE


def require_windows(message: str = "Windows Job containment is unsupported on this platform") -> None:
    """Raise OSError(ENOSYS) when called on a non-Windows host."""
    if os.name != "nt" or kernel is None:
        raise OSError(errno.ENOSYS, message)


def check_win32(result: Any, operation: str) -> Any:
    """Raise OSError with the thread-local Win32 error code when a call fails."""
    if not result:
        err = getattr(ctypes, "get_last_error", lambda: 0)()
        raise OSError(err, f"Windows process containment failed: {operation}")
    return result


_check = check_win32


def cpu_rate_percent_for_cores(cpu_cores: float) -> float:
    """Convert an integer/fractional core allocation to a Windows CPU percentage (0-100]."""
    cores = float(cpu_cores)
    if not math.isfinite(cores) or cores <= 0:
        raise ValueError("cpu_cores must be positive and finite")
    total_cores = os.cpu_count() or 1
    return max(0.01, min(100.0, cores * 100.0 / total_cores))


def query_basic_accounting(job_handle: int) -> JOBOBJECT_BASIC_ACCOUNTING_INFORMATION:
    """Query JOBOBJECT_BASIC_ACCOUNTING_INFORMATION for an open Job handle."""
    require_windows()
    if not job_handle:
        raise OSError(errno.EBADF, "Windows Job handle is closed")
    accounting = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION()
    check_win32(
        kernel.QueryInformationJobObject(
            job_handle,
            JobObjectBasicAccountingInformation,
            ctypes.byref(accounting),
            ctypes.sizeof(accounting),
            None,
        ),
        "Query Job accounting",
    )
    return accounting


def query_active_processes(job_handle: int) -> int:
    """Return ActiveProcesses count for an open Job handle."""
    return int(query_basic_accounting(job_handle).ActiveProcesses)


def query_extended_limits(job_handle: int) -> JOBOBJECT_EXTENDED_LIMIT_INFORMATION:
    """Query JOBOBJECT_EXTENDED_LIMIT_INFORMATION for an open Job handle."""
    require_windows()
    if not job_handle:
        raise OSError(errno.EBADF, "Windows Job handle is closed")
    limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
    check_win32(
        kernel.QueryInformationJobObject(
            job_handle,
            JobObjectExtendedLimitInformation,
            ctypes.byref(limits),
            ctypes.sizeof(limits),
            None,
        ),
        "Query Job limits",
    )
    return limits


def drain_completion_port(completion_port: int | None, max_events: int = 1024) -> list[dict[str, Any]]:
    """Non-blocking drain of queued Job IOCP events up to max_events."""
    require_windows()
    if not completion_port or max_events <= 0:
        return []
    events: list[dict[str, Any]] = []
    for _ in range(max_events):
        message, key, process_id = w.DWORD(), ULONG_PTR(), w.LPVOID()
        ok = kernel.GetQueuedCompletionStatus(
            completion_port,
            ctypes.byref(message),
            ctypes.byref(key),
            ctypes.byref(process_id),
            0,
        )
        if not ok:
            break
        events.append({
            "message": int(message.value),
            "key": int(key.value),
            "pid": int(process_id.value or 0),
            "observed_at": time.time(),
        })
    return events


def terminate_job(job_handle: int | None, exit_code: int = 1, *, check: bool = True) -> bool:
    """Terminate all processes in a Job handle."""
    require_windows()
    if not job_handle:
        if check:
            raise OSError(errno.EBADF, "Windows Job handle is closed")
        return False
    result = kernel.TerminateJobObject(job_handle, int(exit_code))
    if check:
        check_win32(result, "TerminateJobObject")
        return True
    return bool(result)


class WinJobObject:
    """Thread-safe, idempotently closeable wrapper around a Win32 Job Object handle."""

    def __init__(
        self,
        handle: int,
        *,
        completion_port: int | None = None,
        name: str | None = None,
        owns_handles: bool = True,
    ) -> None:
        if not handle:
            raise ValueError("Windows Job handle must be non-null")
        self._lock = threading.RLock()
        self.handle: int | None = handle
        self.completion_port: int | None = completion_port
        self.name: str | None = name
        self._owns_handles = bool(owns_handles)
        self._closed = False
        self._oom_events: list[dict[str, Any]] = []

    @property
    def closed(self) -> bool:
        """Whether this wrapper's Job handle has been closed or detached."""
        with self._lock:
            return self._closed

    @classmethod
    def create(
        cls,
        name: str | None = None,
        *,
        kill_on_close: bool = True,
        memory_bytes: int | None = None,
        job_memory_bytes: int | None = None,
        cpu_rate_percent: float | None = None,
        attach_iocp: bool = False,
        exclusive: bool = False,
        non_inheritable: bool = True,
    ) -> WinJobObject:
        """Create and configure a Windows Job Object."""
        return create_job(
            name=name,
            kill_on_close=kill_on_close,
            memory_bytes=memory_bytes,
            job_memory_bytes=job_memory_bytes,
            cpu_rate_percent=cpu_rate_percent,
            attach_iocp=attach_iocp,
            exclusive=exclusive,
            non_inheritable=non_inheritable,
        )

    @classmethod
    def open(
        cls,
        name: str,
        *,
        access: int = JOB_OBJECT_QUERY,
        inherit_handle: bool = False,
    ) -> WinJobObject:
        """Open an existing named Windows Job Object."""
        return open_job(name, access=access, inherit_handle=inherit_handle)

    def _require_open_handle(self) -> int:
        if self._closed or not self.handle:
            raise OSError(errno.EBADF, "Windows Job handle is closed")
        return self.handle

    def assign_process(self, process_handle: int) -> None:
        """Assign an open Win32 process handle to this Job."""
        require_windows()
        if not process_handle:
            raise ValueError("process_handle must be non-null")
        with self._lock:
            handle = self._require_open_handle()
            check_win32(kernel.AssignProcessToJobObject(handle, process_handle), "AssignProcessToJobObject")

    def assign_current_process(self) -> None:
        """Assign the current process to this Job."""
        require_windows()
        with self._lock:
            handle = self._require_open_handle()
            check_win32(
                kernel.AssignProcessToJobObject(handle, kernel.GetCurrentProcess()),
                "AssignProcessToJobObject",
            )

    def basic_accounting(self) -> JOBOBJECT_BASIC_ACCOUNTING_INFORMATION:
        """Query Win32 basic accounting information for this Job."""
        with self._lock:
            return query_basic_accounting(self._require_open_handle())

    def extended_limits(self) -> JOBOBJECT_EXTENDED_LIMIT_INFORMATION:
        """Query Win32 extended limit and peak memory information for this Job."""
        with self._lock:
            return query_extended_limits(self._require_open_handle())

    def active_process_count(self) -> int:
        """Return the number of active processes currently in this Job."""
        return int(self.basic_accounting().ActiveProcesses)

    def has_active_processes(self) -> bool:
        """Return True when at least one process is active inside this Job."""
        return self.active_process_count() > 0

    def drain_completion_events(self, max_events: int = 1024) -> list[dict[str, Any]]:
        """Non-blocking drain of raw IOCP packets associated with this Job."""
        with self._lock:
            if self._closed or not self.completion_port:
                return []
            return drain_completion_port(self.completion_port, max_events=max_events)

    def poll_oom_event(self, max_events: int = 1024) -> dict[str, Any] | None:
        """Non-blocking poll for the next memory-limit violation IOCP notification."""
        with self._lock:
            if self._closed:
                return None
            if self._oom_events:
                return self._oom_events.pop(0)
            if not self.completion_port:
                return None
            for event in drain_completion_port(self.completion_port, max_events=max_events):
                if event["message"] in {JOB_OBJECT_MSG_PROCESS_MEMORY_LIMIT, JOB_OBJECT_MSG_JOB_MEMORY_LIMIT}:
                    self._oom_events.append({
                        "source": "windows_job_memory_limit",
                        "message": event["message"],
                        "pid": event["pid"],
                        "observed_at": event["observed_at"],
                    })
            return self._oom_events.pop(0) if self._oom_events else None

    def terminate(self, exit_code: int = 1, *, check: bool = True) -> bool:
        """Terminate all processes currently inside this Job."""
        require_windows()
        with self._lock:
            if self._closed or not self.handle:
                if check:
                    raise OSError(errno.EBADF, "Windows Job handle is closed")
                return False
            return terminate_job(self.handle, exit_code=exit_code, check=check)

    def detach(self) -> int:
        """Transfer raw Job handle ownership to the caller and close any IOCP handle."""
        with self._lock:
            handle = self._require_open_handle()
            port = self.completion_port
            self.handle = None
            self.completion_port = None
            self._owns_handles = False
            self._closed = True
            if port and kernel is not None:
                kernel.CloseHandle(port)
            return int(handle)

    def close(self, *, check: bool = False) -> None:
        """Idempotently close the Job handle and optional IOCP handle."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            job_handle = self.handle
            port_handle = self.completion_port
            self.handle = None
            self.completion_port = None
            if not self._owns_handles or kernel is None:
                return
            first_error: OSError | None = None
            for label, handle in (("Close Job handle", job_handle), ("Close Job completion port", port_handle)):
                if not handle:
                    continue
                try:
                    if check:
                        check_win32(kernel.CloseHandle(handle), label)
                    else:
                        kernel.CloseHandle(handle)
                except OSError as error:
                    if first_error is None:
                        first_error = error
            if first_error is not None:
                raise first_error

    def __enter__(self) -> WinJobObject:
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass


def _validate_job_name(name: str | None, *, required: bool = False) -> None:
    if name is None:
        if required:
            raise ValueError("Windows Job name must be a non-empty string")
        return
    if not isinstance(name, str) or not name or "\x00" in name:
        raise ValueError("Windows Job name must be a non-empty string without NUL bytes")


def create_job(
    name: str | None = None,
    kill_on_close: bool = True,
    memory_bytes: int | None = None,
    job_memory_bytes: int | None = None,
    cpu_rate_percent: float | None = None,
    attach_iocp: bool = False,
    *,
    exclusive: bool = False,
    non_inheritable: bool = True,
) -> WinJobObject:
    """Create and configure a Windows Job Object wrapped in WinJobObject."""
    _validate_job_name(name, required=False)
    if memory_bytes is not None and int(memory_bytes) <= 0:
        raise ValueError("memory_bytes must be positive")
    if job_memory_bytes is not None and int(job_memory_bytes) <= 0:
        raise ValueError("job_memory_bytes must be positive")
    if cpu_rate_percent is not None:
        rate_percent = float(cpu_rate_percent)
        if not math.isfinite(rate_percent) or rate_percent <= 0:
            raise ValueError("cpu_rate_percent must be positive and finite")
    else:
        rate_percent = None

    require_windows()
    getattr(ctypes, "set_last_error", lambda *_: None)(0)
    handle = check_win32(kernel.CreateJobObjectW(None, name), "CreateJobObjectW")
    if exclusive and name is not None and getattr(ctypes, "get_last_error", lambda: 0)() == ERROR_ALREADY_EXISTS:
        kernel.CloseHandle(handle)
        raise OSError(ERROR_ALREADY_EXISTS, f"Windows Job {name!r} already exists")

    completion_port: int | None = None
    try:
        if non_inheritable:
            check_win32(kernel.SetHandleInformation(handle, HANDLE_FLAG_INHERIT, 0), "SetHandleInformation")

        limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
        limit_flags = 0
        if kill_on_close:
            limit_flags |= JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        if memory_bytes is not None:
            limit_flags |= JOB_OBJECT_LIMIT_PROCESS_MEMORY
            limits.ProcessMemoryLimit = int(memory_bytes)
        if job_memory_bytes is not None:
            limit_flags |= JOB_OBJECT_LIMIT_JOB_MEMORY
            limits.JobMemoryLimit = int(job_memory_bytes)
        if limit_flags:
            limits.BasicLimitInformation.LimitFlags = limit_flags
            check_win32(
                kernel.SetInformationJobObject(
                    handle,
                    JobObjectExtendedLimitInformation,
                    ctypes.byref(limits),
                    ctypes.sizeof(limits),
                ),
                "Job limits",
            )

        if attach_iocp:
            completion_port = check_win32(
                kernel.CreateIoCompletionPort(ctypes.c_void_p(-1), None, 0, 1),
                "Job completion port",
            )
            association = JOBOBJECT_ASSOCIATE_COMPLETION_PORT(
                ctypes.c_void_p(JOB_IOCP_DEFAULT_KEY),
                completion_port,
            )
            check_win32(
                kernel.SetInformationJobObject(
                    handle,
                    JobObjectAssociateCompletionPortInformation,
                    ctypes.byref(association),
                    ctypes.sizeof(association),
                ),
                "Job completion association",
            )

        if rate_percent is not None:
            cpu_rate = max(1, min(10000, int(rate_percent * 100)))
            rate = JOBOBJECT_CPU_RATE_CONTROL_INFORMATION(
                JOB_OBJECT_CPU_RATE_CONTROL_ENABLE | JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP,
                cpu_rate,
            )
            check_win32(
                kernel.SetInformationJobObject(
                    handle,
                    JobObjectCpuRateControlInformation,
                    ctypes.byref(rate),
                    ctypes.sizeof(rate),
                ),
                "CPU rate",
            )
    except BaseException:
        if completion_port:
            kernel.CloseHandle(completion_port)
        kernel.CloseHandle(handle)
        raise

    return WinJobObject(handle, completion_port=completion_port, name=name, owns_handles=True)


def open_job(
    name: str,
    *,
    access: int = JOB_OBJECT_QUERY,
    inherit_handle: bool = False,
) -> WinJobObject:
    """Open an existing named Windows Job Object."""
    _validate_job_name(name, required=True)
    require_windows()
    getattr(ctypes, "set_last_error", lambda *_: None)(0)
    handle = check_win32(
        kernel.OpenJobObjectW(access, bool(inherit_handle), name),
        "OpenJobObjectW",
    )
    return WinJobObject(handle, name=name, owns_handles=True)


__all__ = [
    "ERROR_ALREADY_EXISTS",
    "ERROR_FILE_NOT_FOUND",
    "HANDLE_FLAG_INHERIT",
    "INVALID_HANDLE_VALUE",
    "IO_COUNTERS",
    "JOBOBJECT_ASSOCIATE_COMPLETION_PORT",
    "JOBOBJECT_BASIC_ACCOUNTING_INFORMATION",
    "JOBOBJECT_BASIC_LIMIT_INFORMATION",
    "JOBOBJECT_CPU_RATE_CONTROL_INFORMATION",
    "JOBOBJECT_EXTENDED_LIMIT_INFORMATION",
    "JOB_IOCP_DEFAULT_KEY",
    "JOB_OBJECT_ALL_ACCESS",
    "JOB_OBJECT_ASSIGN_PROCESS",
    "JOB_OBJECT_CPU_RATE_CONTROL_ENABLE",
    "JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP",
    "JOB_OBJECT_CPU_RATE_CONTROL_NOTIFY",
    "JOB_OBJECT_CPU_RATE_CONTROL_WEIGHT_BASED",
    "JOB_OBJECT_LIMIT_ACTIVE_PROCESS",
    "JOB_OBJECT_LIMIT_AFFINITY",
    "JOB_OBJECT_LIMIT_BREAKAWAY_OK",
    "JOB_OBJECT_LIMIT_DIE_ON_UNHANDLED_EXCEPTION",
    "JOB_OBJECT_LIMIT_JOB_MEMORY",
    "JOB_OBJECT_LIMIT_JOB_TIME",
    "JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE",
    "JOB_OBJECT_LIMIT_PRESERVE_JOB_TIME",
    "JOB_OBJECT_LIMIT_PRIORITY_CLASS",
    "JOB_OBJECT_LIMIT_PROCESS_MEMORY",
    "JOB_OBJECT_LIMIT_PROCESS_TIME",
    "JOB_OBJECT_LIMIT_SCHEDULING_CLASS",
    "JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK",
    "JOB_OBJECT_LIMIT_WORKINGSET",
    "JOB_OBJECT_MSG_ABNORMAL_EXIT_PROCESS",
    "JOB_OBJECT_MSG_ACTIVE_PROCESS_LIMIT",
    "JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO",
    "JOB_OBJECT_MSG_END_OF_JOB_TIME",
    "JOB_OBJECT_MSG_END_OF_PROCESS_TIME",
    "JOB_OBJECT_MSG_EXIT_PROCESS",
    "JOB_OBJECT_MSG_JOB_MEMORY_LIMIT",
    "JOB_OBJECT_MSG_NEW_PROCESS",
    "JOB_OBJECT_MSG_PROCESS_MEMORY_LIMIT",
    "JOB_OBJECT_QUERY",
    "JOB_OBJECT_SET_ATTRIBUTES",
    "JOB_OBJECT_TERMINATE",
    "JobObjectAssociateCompletionPortInformation",
    "JobObjectBasicAccountingInformation",
    "JobObjectBasicLimitInformation",
    "JobObjectCpuRateControlInformation",
    "JobObjectExtendedLimitInformation",
    "OVERLAPPED",
    "SECURITY_ATTRIBUTES",
    "SIZE_T",
    "ULONG_PTR",
    "WinJobObject",
    "_check",
    "check_win32",
    "cpu_rate_percent_for_cores",
    "create_job",
    "drain_completion_port",
    "kernel",
    "open_job",
    "query_active_processes",
    "query_basic_accounting",
    "query_extended_limits",
    "require_windows",
    "terminate_job",
    "w",
]
