"""Resolve the pinned SDK runtime before registering a model execution.

The pinned runtime wheel's Windows lookup uses platform.machine(), which may
return an empty cached WMI result. Resolve its documented package layout with
native Windows identity instead, retaining the wheel's resource validation.
"""

from __future__ import annotations

import ctypes
import importlib
import importlib.metadata
import os
import platform
import subprocess
import sys
import sysconfig
from functools import lru_cache
from pathlib import Path


PINNED_PACKAGE_VERSION = "0.2.1rc2"
PINNED_EXECUTABLE_VERSION = "0.2.1-rc.2"


class _Unavailable(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


def _windows_architecture() -> tuple[str, str]:
    """Return native host and current process identity without WMI or env vars.

    IsWow64Process2 identifies an ARM64 host even when Python runs under x64
    emulation. Older Windows uses GetNativeSystemInfo and the Python build ABI.
    An unrecognized native identity is never replaced by a guessed AMD64 value.
    """
    from ctypes import wintypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    current_process = kernel.GetCurrentProcess
    current_process.argtypes = []
    current_process.restype = wintypes.HANDLE
    machines = {0x014C: "x86", 0x8664: "x64", 0xAA64: "arm64"}
    try:
        query = kernel.IsWow64Process2
    except AttributeError:
        query = None
    if query is not None:
        query.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.USHORT),
                          ctypes.POINTER(wintypes.USHORT)]
        query.restype = wintypes.BOOL
        process_machine, native_machine = wintypes.USHORT(), wintypes.USHORT()
        if not query(current_process(), ctypes.byref(process_machine), ctypes.byref(native_machine)):
            raise ctypes.WinError(ctypes.get_last_error())
        native = machines.get(native_machine.value)
        process = machines.get(process_machine.value or native_machine.value)
        if native is None or process is None:
            raise OSError("Windows returned an unsupported processor identity")
        return native, process

    class SystemInfo(ctypes.Structure):
        _fields_ = [("architecture", wintypes.WORD), ("reserved", wintypes.WORD),
                    ("page_size", wintypes.DWORD), ("minimum_address", ctypes.c_void_p),
                    ("maximum_address", ctypes.c_void_p), ("active_processor_mask", ctypes.c_size_t),
                    ("processor_count", wintypes.DWORD), ("processor_type", wintypes.DWORD),
                    ("allocation_granularity", wintypes.DWORD), ("processor_level", wintypes.WORD),
                    ("processor_revision", wintypes.WORD)]

    query = kernel.GetNativeSystemInfo
    query.argtypes = [ctypes.POINTER(SystemInfo)]
    query.restype = None
    info = SystemInfo()
    query(ctypes.byref(info))
    native = {0: "x86", 9: "x64", 12: "arm64"}.get(info.architecture)
    process = {"win32": "x86", "win-amd64": "x64",
               "win-arm64": "arm64"}.get(sysconfig.get_platform())
    if native is None or process is None:
        raise OSError("Windows returned an unsupported processor identity")
    return native, process


def _platform_tag() -> str:
    if sys.platform == "win32":
        try:
            native, process = _windows_architecture()
        except (OSError, AttributeError):
            raise _Unavailable("dsh_runtime_architecture_unknown",
                               "无法通过 Windows 原生 API 确认架构；未选择 DSH runtime") from None
        # The pinned wheel supports Windows x64 only. Python's build ABI is
        # independent of environment variables and provides a second check.
        if (native != "x64" or process != "x64" or ctypes.sizeof(ctypes.c_void_p) != 8
                or sysconfig.get_platform() != "win-amd64"):
            raise _Unavailable("dsh_runtime_architecture_unsupported",
                               "锁定的 DSH runtime 仅支持 Windows x64 宿主与 x64 Python；当前架构不受支持")
        return "win-x64"
    system = {"linux": "linux", "darwin": "macos"}.get(sys.platform)
    architecture = {"x86_64": "x64", "amd64": "x64", "arm64": "arm64",
                    "aarch64": "arm64"}.get(platform.machine().lower())
    if system is None or architecture is None:
        raise _Unavailable("dsh_runtime_architecture_unsupported",
                           "锁定的 DSH runtime 不支持当前操作系统或架构")
    return f"{system}-{architecture}"


def _bundled_executable() -> Path:
    tag = _platform_tag()
    try:
        package = importlib.import_module("deepseek_harness_runtime")
        root = package.bundled_package_dir()
    except ImportError:
        raise _Unavailable("dsh_runtime_missing", "未安装匹配的官方 DSH runtime 包") from None
    except FileNotFoundError:
        raise _Unavailable("dsh_runtime_manifest_missing", "官方 DSH runtime 包的元数据清单缺失") from None
    except (OSError, ValueError, AttributeError):
        raise _Unavailable("dsh_runtime_package_invalid", "无法读取官方 DSH runtime 包") from None
    extension = ".exe" if tag.startswith("win-") else ""
    executable = (root / "runtime" / f"deepseek-harness-sdk-runtime-{tag}{extension}").resolve()
    if not executable.is_file():
        raise _Unavailable("dsh_runtime_executable_missing", "匹配当前架构的官方 DSH 可执行文件缺失")
    ripgrep = (executable.with_name(executable.stem + "-rg.exe") if tag.startswith("win-")
               else Path(str(executable) + "-rg"))
    if not ripgrep.is_file():
        raise _Unavailable("dsh_runtime_sidecar_missing", "官方 DSH runtime 的 ripgrep 辅助程序缺失")
    if tag.startswith("macos-") and not Path(str(executable) + "-spawn-helper").is_file():
        raise _Unavailable("dsh_runtime_sidecar_missing", "官方 DSH runtime 的 macOS spawn helper 缺失")
    resources = executable.with_name(tag)
    if not (resources / "downloads.json").is_file():
        raise _Unavailable("dsh_runtime_manifest_missing", "官方 DSH runtime 的资源下载清单缺失")
    try:
        # Keep the pinned SDK's target, identity, Office skill and pnpm checks.
        metadata = package.validate_downloads(resources, tag)
        if metadata.get("version") != PINNED_EXECUTABLE_VERSION:
            raise ValueError("download manifest version does not match the pinned runtime")
    except FileNotFoundError:
        raise _Unavailable("dsh_runtime_sidecar_missing", "官方 DSH runtime 的 Office 技能资源缺失") from None
    except (OSError, ValueError, AttributeError):
        raise _Unavailable("dsh_runtime_manifest_invalid", "官方 DSH runtime 的资源清单无效、架构或版本不匹配") from None
    return executable


def _file_identity(path: Path) -> tuple[int, int, int, int, int]:
    try:
        details = path.stat()
        if not path.is_file():
            raise OSError("not a regular file")
    except OSError:
        raise _Unavailable("dsh_runtime_executable_missing", "指定的官方 DSH 可执行文件缺失或不可读取") from None
    return (details.st_dev, details.st_ino, details.st_size, details.st_mtime_ns, details.st_ctime_ns)


@lru_cache(maxsize=32)
def _probe_version(path: str, identity: tuple[int, int, int, int, int]) -> str:
    executable = Path(path)
    if _file_identity(executable) != identity:
        raise _Unavailable("dsh_runtime_changed", "DSH 可执行文件在验证期间发生变化，请重新检查")
    try:
        # The download selector takes precedence inside the native runtime; a
        # version-only check must never inherit an accidental download request.
        env = {key: value for key, value in os.environ.items() if key != "DSH_RUNTIME_DOWNLOAD"}
        result = subprocess.run([path, "--version"], stdin=subprocess.DEVNULL, capture_output=True,
                                text=True, encoding="utf-8", errors="replace", timeout=10, env=env,
                                creationflags=0x08000000 if os.name == "nt" else 0)
    except (OSError, subprocess.TimeoutExpired):
        raise _Unavailable("dsh_runtime_probe_failed", "官方 DSH 可执行文件版本检查失败或超时") from None
    if _file_identity(executable) != identity:
        raise _Unavailable("dsh_runtime_changed", "DSH 可执行文件在验证期间发生变化，请重新检查")
    if result.returncode != 0:
        raise _Unavailable("dsh_runtime_probe_failed", "官方 DSH 可执行文件版本检查未正常退出")
    if result.stdout.strip() != PINNED_EXECUTABLE_VERSION:
        raise _Unavailable("dsh_runtime_version_mismatch",
                           "指定的官方 DSH 可执行文件不是锁定的 0.2.1-rc.2 版本")
    return PINNED_EXECUTABLE_VERSION


def runtime_availability() -> dict:
    """Return a verified absolute dsh_bin, or a specific unavailable reason.

    Only successful executable probes are cached, keyed by file identity. All
    package metadata, resource validation and file existence checks run again
    on each availability request, including heartbeat requests.
    """
    try:
        try:
            sdk = importlib.metadata.version("deepseek-harness-sdk")
        except importlib.metadata.PackageNotFoundError:
            raise _Unavailable("dsh_sdk_missing", "未安装官方 deepseek-harness-sdk；真实研究被阻止") from None
        if sdk != PINNED_PACKAGE_VERSION:
            raise _Unavailable("dsh_version_unverified", "角色工具策略仅核验 SDK/runtime 0.2.1rc2")
        explicit = os.environ.get("AUTORESEARCH_DSH_BIN")
        if explicit:
            try:
                executable = Path(explicit).expanduser().resolve()
            except (OSError, ValueError, RuntimeError):
                raise _Unavailable("dsh_runtime_executable_missing", "AUTORESEARCH_DSH_BIN 指定的路径无效") from None
            runtime = sdk
            source = "explicit_official_cli"
        else:
            try:
                runtime = importlib.metadata.version("deepseek-harness-runtime-bin")
            except importlib.metadata.PackageNotFoundError:
                raise _Unavailable("dsh_runtime_missing", "未安装匹配的原生 runtime；也可以通过 AUTORESEARCH_DSH_BIN 显式选择匹配版本的官方 CLI") from None
            if runtime != sdk:
                raise _Unavailable("dsh_version_mismatch", "DSH SDK 与 runtime 版本不匹配")
            executable = _bundled_executable()
            source = "bundled_native"
        identity = _file_identity(executable)
        _probe_version(str(executable), identity)
        if _file_identity(executable) != identity:
            raise _Unavailable("dsh_runtime_changed", "DSH 可执行文件在验证期间发生变化，请重新检查")
        return {"available": True, "sdk_version": sdk, "runtime_version": runtime,
                "runtime_source": source, "dsh_bin": str(executable), "profile": "sdk"}
    except _Unavailable as error:
        return {"available": False, "code": error.code, "message": error.message}
