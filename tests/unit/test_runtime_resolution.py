"""Runtime discovery uses native Windows identity and validates real package files."""

import importlib
import importlib.metadata
import importlib.util
import json
import os
import platform
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest


@pytest.mark.skipif(sys.platform != "win32" or importlib.util.find_spec("deepseek_harness_runtime") is None,
                    reason="Requires the optional installed Windows native runtime")
def test_bundled_runtime_returns_verified_path_without_processor_environment(monkeypatch):
    assert importlib.util.find_spec("backend.adapters.runtime_resolution") is not None, (
        "bundled availability must resolve and verify its executable before SDK startup"
    )
    resolver = importlib.import_module("backend.adapters.runtime_resolution")
    monkeypatch.delenv("AUTORESEARCH_DSH_BIN", raising=False)
    for name in ("PROCESSOR_ARCHITECTURE", "PROCESSOR_ARCHITEW6432", "PROCESSOR_IDENTIFIER"):
        monkeypatch.delenv(name, raising=False)
    # This reproduces both missing WMI results and a cached empty platform identity.
    monkeypatch.setattr(platform, "machine", lambda: "")
    result = resolver.runtime_availability()
    assert result["available"], result
    executable = Path(result["dsh_bin"])
    assert executable.is_absolute() and executable.is_file()
    assert result["runtime_source"] == "bundled_native"
    version_env = {key: value for key, value in os.environ.items() if key != "DSH_RUNTIME_DOWNLOAD"}
    assert subprocess.run([str(executable), "--version"], capture_output=True, text=True,
                          timeout=10, env=version_env, creationflags=0x08000000).stdout.strip() == "0.2.1-rc.2"


@pytest.fixture
def resolver(monkeypatch):
    module = importlib.import_module("backend.adapters.runtime_resolution")
    module._probe_version.cache_clear()
    monkeypatch.delenv("AUTORESEARCH_DSH_BIN", raising=False)
    real_version = importlib.metadata.version
    monkeypatch.setattr(module.importlib.metadata, "version",
                        lambda name: "0.2.1rc2" if name in {"deepseek-harness-sdk",
                        "deepseek-harness-runtime-bin"} else real_version(name))
    return module


@pytest.fixture
def bundle(tmp_path, monkeypatch, resolver):
    if sys.platform != "win32":
        pytest.skip("Native executable fixtures require Windows")
    package = pytest.importorskip("deepseek_harness_runtime")
    installed = Path(package.__file__).resolve().parent
    root = tmp_path / "deepseek_harness_runtime"
    root.mkdir()
    (root / "deepseek-harness-runtime.json").write_text(
        '{"name":"deepseek-harness-runtime-bin","version":"0.0.0-dev"}', encoding="utf-8")
    binary = root / "runtime" / "deepseek-harness-sdk-runtime-win-x64.exe"
    binary.parent.mkdir()
    # The 273 MB production executable is immutable; linking avoids unnecessary copies.
    os.link(installed / "runtime" / binary.name, binary)
    binary.with_name(binary.stem + "-rg.exe").write_bytes(b"sidecar fixture")
    resources = binary.parent / "win-x64"
    resources.mkdir()
    downloads = {"version": "0.2.1-rc.2", "target": "win-x64",
                 "identity": "a" * 64, "office": [{"name": "fixture"}], "pnpm": {}}
    (resources / "downloads.json").write_text(json.dumps(downloads), encoding="utf-8")
    for kind in ("docx", "pptx", "xlsx"):
        skill = resources / "office-skills" / ("office-" + kind) / "SKILL.md"
        skill.parent.mkdir(parents=True)
        skill.write_text("fixture", encoding="utf-8")
    monkeypatch.setattr(package, "__file__", str(root / "__init__.py"))
    monkeypatch.setattr(resolver, "_windows_architecture", lambda: ("x64", "x64"))
    return root, binary, resources


@pytest.mark.parametrize("value", [None, "", "AMD64", "ARM64"])
def test_windows_resolution_ignores_environment_and_wmi_identity(value, bundle, resolver, monkeypatch):
    for name in ("PROCESSOR_ARCHITECTURE", "PROCESSOR_ARCHITEW6432"):
        if value is None:
            monkeypatch.delenv(name, raising=False)
        else:
            monkeypatch.setenv(name, value)
    def unavailable_wmi():
        raise AssertionError("Windows resolution must not query platform.machine/WMI")
    monkeypatch.setattr(platform, "machine", unavailable_wmi)
    result = resolver.runtime_availability()
    assert result["available"], result
    assert result["dsh_bin"] == str(bundle[1].resolve())


@pytest.mark.parametrize("native,process,abi", [
    ("arm64", "x64", "win-amd64"),
    ("arm64", "arm64", "win-arm64"),
    ("x64", "x86", "win32"),
    ("x64", "x64", "win-arm64"),
    ("x86", "x86", "win32"),
])
def test_unsupported_native_or_python_architecture_is_not_classified_x64(
        native, process, abi, bundle, resolver, monkeypatch):
    monkeypatch.setattr(resolver, "_windows_architecture", lambda: (native, process))
    monkeypatch.setattr(resolver.sysconfig, "get_platform", lambda: abi)
    result = resolver.runtime_availability()
    assert not result["available"]
    assert result["code"] == "dsh_runtime_architecture_unsupported"
    assert "dsh_bin" not in result


def test_unknown_native_architecture_has_specific_failure(bundle, resolver, monkeypatch):
    def unavailable_native_api():
        raise OSError("native API unavailable")
    monkeypatch.setattr(resolver, "_windows_architecture", unavailable_native_api)
    result = resolver.runtime_availability()
    assert not result["available"]
    assert result["code"] == "dsh_runtime_architecture_unknown"


@pytest.mark.parametrize("component,code", [
    ("executable", "dsh_runtime_executable_missing"),
    ("ripgrep", "dsh_runtime_sidecar_missing"),
    ("package_manifest", "dsh_runtime_manifest_missing"),
    ("downloads", "dsh_runtime_manifest_missing"),
    ("office_skill", "dsh_runtime_sidecar_missing"),
])
def test_missing_bundled_component_is_unavailable(component, code, bundle, resolver):
    root, binary, resources = bundle
    paths = {"executable": binary, "ripgrep": binary.with_name(binary.stem + "-rg.exe"),
             "package_manifest": root / "deepseek-harness-runtime.json",
             "downloads": resources / "downloads.json",
             "office_skill": resources / "office-skills/office-docx/SKILL.md"}
    paths[component].unlink()
    result = resolver.runtime_availability()
    assert not result["available"]
    assert result["code"] == code


@pytest.mark.parametrize("updates", [
    {"target": "win-arm64"}, {"identity": "wrong"}, {"version": "0.1.0"},
])
def test_invalid_or_wrong_version_download_manifest_is_rejected(updates, bundle, resolver):
    manifest = bundle[2] / "downloads.json"
    data = json.loads(manifest.read_text(encoding="utf-8"))
    data.update(updates)
    manifest.write_text(json.dumps(data), encoding="utf-8")
    result = resolver.runtime_availability()
    assert not result["available"]
    assert result["code"] == "dsh_runtime_manifest_invalid"


def test_malformed_download_manifest_is_reported(bundle, resolver):
    (bundle[2] / "downloads.json").write_text("{", encoding="utf-8")
    result = resolver.runtime_availability()
    assert not result["available"]
    assert result["code"] == "dsh_runtime_manifest_invalid"


@pytest.mark.parametrize("package,version,code", [
    ("deepseek-harness-sdk", None, "dsh_sdk_missing"),
    ("deepseek-harness-sdk", "0.2.0", "dsh_version_unverified"),
    ("deepseek-harness-runtime-bin", None, "dsh_runtime_missing"),
    ("deepseek-harness-runtime-bin", "0.2.0", "dsh_version_mismatch"),
])
def test_package_version_gate_is_preserved(package, version, code, resolver, monkeypatch):
    real_version = importlib.metadata.version
    def lookup(name):
        if name == package:
            if version is None:
                raise importlib.metadata.PackageNotFoundError(name)
            return version
        return real_version(name)
    monkeypatch.setattr(resolver.importlib.metadata, "version", lookup)
    result = resolver.runtime_availability()
    assert not result["available"]
    assert result["code"] == code


def test_explicit_override_wins_over_unavailable_bundled_package(bundle, resolver, monkeypatch):
    binary = bundle[1]
    (bundle[0] / "deepseek-harness-runtime.json").unlink()
    real_version = importlib.metadata.version
    def lookup(name):
        if name == "deepseek-harness-runtime-bin":
            raise importlib.metadata.PackageNotFoundError(name)
        return real_version(name)
    monkeypatch.setattr(resolver.importlib.metadata, "version", lookup)
    monkeypatch.setenv("AUTORESEARCH_DSH_BIN", os.path.relpath(binary))
    result = resolver.runtime_availability()
    assert result["available"], result
    assert result["dsh_bin"] == str(binary.resolve())
    assert result["runtime_source"] == "explicit_official_cli"


def test_invalid_explicit_override_does_not_fall_back_to_bundle(bundle, resolver, monkeypatch):
    monkeypatch.setenv("AUTORESEARCH_DSH_BIN", str(bundle[0] / "missing.exe"))
    result = resolver.runtime_availability()
    assert not result["available"]
    assert result["code"] == "dsh_runtime_executable_missing"


def test_explicit_wrong_version_is_unavailable(resolver, monkeypatch):
    monkeypatch.setenv("AUTORESEARCH_DSH_BIN", sys.executable)
    result = resolver.runtime_availability()
    assert not result["available"]
    assert result["code"] == "dsh_runtime_version_mismatch"


def test_successful_version_probe_is_cached_but_removed_file_is_unavailable(bundle, resolver, monkeypatch):
    first = resolver.runtime_availability()
    assert first["available"], first
    def unexpected_probe(*args, **kwargs):
        raise AssertionError("an unchanged file must reuse its verified version")
    monkeypatch.setattr(resolver.subprocess, "run", unexpected_probe)
    assert resolver.runtime_availability()["available"]
    bundle[1].unlink()
    result = resolver.runtime_availability()
    assert not result["available"]
    assert result["code"] == "dsh_runtime_executable_missing"


def test_replacing_cached_executable_requires_new_version_validation(bundle, resolver):
    assert resolver.runtime_availability()["available"]
    binary = bundle[1]
    binary.unlink()
    shutil.copyfile(sys.executable, binary)
    result = resolver.runtime_availability()
    assert not result["available"]
    # A relocated Python launcher may lack its DLLs; either way, the old
    # successful DSH version must not certify this replacement executable.
    assert result["code"] in {"dsh_runtime_version_mismatch", "dsh_runtime_probe_failed"}


def test_version_probe_timeout_is_specific_and_retryable(bundle, resolver, monkeypatch):
    def timeout(command, **kwargs):
        raise subprocess.TimeoutExpired(command, 10)
    monkeypatch.setattr(resolver.subprocess, "run", timeout)
    result = resolver.runtime_availability()
    assert not result["available"]
    assert result["code"] == "dsh_runtime_probe_failed"


def test_changes_during_probe_are_not_certified(bundle, resolver, monkeypatch):
    real_run = subprocess.run
    def replace_after_probe(command, **kwargs):
        result = real_run(command, **kwargs)
        bundle[1].unlink()
        shutil.copyfile(sys.executable, bundle[1])
        return result
    monkeypatch.setattr(resolver.subprocess, "run", replace_after_probe)
    result = resolver.runtime_availability()
    assert not result["available"]
    assert result["code"] == "dsh_runtime_changed"


@pytest.mark.skipif(sys.platform != "win32", reason="Windows API fallback")
@pytest.mark.parametrize("native_word,abi,want_available", [
    (9, "win-amd64", True), (12, "win-amd64", False), (0, "win32", False),
])
def test_native_system_info_fallback_preserves_host_and_python_identity(
        native_word, abi, want_available, resolver, monkeypatch):
    def get_current_process():
        return -1
    def get_native_system_info(pointer):
        pointer._obj.architecture = native_word
    kernel = SimpleNamespace(GetCurrentProcess=get_current_process,
                             GetNativeSystemInfo=get_native_system_info)
    monkeypatch.setattr(resolver.ctypes, "WinDLL", lambda *args, **kwargs: kernel)
    monkeypatch.setattr(resolver.sysconfig, "get_platform", lambda: abi)
    if want_available:
        assert resolver._platform_tag() == "win-x64"
    else:
        with pytest.raises(Exception) as failure:
            resolver._platform_tag()
        assert failure.value.code == "dsh_runtime_architecture_unsupported"


@pytest.mark.skipif(sys.platform != "win32", reason="Windows native processor API")
@pytest.mark.parametrize("native_machine,process_machine,want_code", [
    (0x8664, 0, None),
    (0xAA64, 0x8664, "dsh_runtime_architecture_unsupported"),
    (0xAA64, 0, "dsh_runtime_architecture_unsupported"),
    (0x8664, 0x014C, "dsh_runtime_architecture_unsupported"),
])
def test_wow64_process2_keeps_native_host_identity_under_emulation(
        native_machine, process_machine, want_code, resolver, monkeypatch):
    def get_current_process():
        return -1
    def is_wow64_process2(handle, process, native):
        process._obj.value = process_machine
        native._obj.value = native_machine
        return True
    kernel = SimpleNamespace(GetCurrentProcess=get_current_process, IsWow64Process2=is_wow64_process2)
    monkeypatch.setattr(resolver.ctypes, "WinDLL", lambda *args, **kwargs: kernel)
    monkeypatch.setattr(resolver.sysconfig, "get_platform", lambda: "win-amd64")
    if want_code is None:
        assert resolver._platform_tag() == "win-x64"
    else:
        with pytest.raises(Exception) as failure:
            resolver._platform_tag()
        assert failure.value.code == want_code
