"""Regression tests for P1.8 protocol and tool hardening."""
from __future__ import annotations

import concurrent.futures
import hashlib
import io
import json
import os
import threading
import time
import urllib.error
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from backend.adapters.dsh import parse_final_object
from backend.adapters.gateway import ToolGateway
from backend.adapters.inputs import ResearchInputs
from backend.adapters.output_contract import bind_metadata, model_contract
from backend.persistence.store import Store
from backend.runtime.control import ControlClient, ControlSupervisor, ControlUnavailable
from backend.runtime.light_cpu import LightCpuService
from backend.runtime.light_cpu_dsh_child import MAX_RESULT_JSON_BYTES, main as dsh_child_main, read_bounded_result_text
from backend.runtime.recovery import retryable_failure
from backend.runtime.runner_http import create_app as create_runner_app
from backend.runtime.runner_resources import ResourceConflict, ResourceService
from packages.contracts.research import ExperimentSpec, GodDecision, MessageReply, digest


@pytest.mark.parametrize("raw", ["[]", '"scalar"', "123", "true", "null"])
def test_output_contract_non_dict_json_raises_value_error(raw):
    context = {"spec_id": "s", "spec_version": 1, "deadline_at": "2030-01-01T00:00:00Z"}
    contract = model_contract(ExperimentSpec, context)
    with pytest.raises(ValueError):
        contract.model_validate_json(raw)
    with pytest.raises(ValueError):
        parse_final_object(raw, contract, finish_reason="completed", record_repair=lambda _: None)
    with pytest.raises(ValueError):
        bind_metadata(ExperimentSpec, json.loads(raw), context)


def test_output_contract_backfills_blank_target_schema_hash():
    expected_hash = digest(MessageReply.model_json_schema())
    # Case 1: snapshot contains target_schema while request target_schema_hash is blank.
    context_from_snapshot = {
        "arbitration_request": {"arbitration_id": "arb-1", "snapshot_hash": "snap-1", "target_schema_hash": "  "},
        "snapshot": {"target_schema": MessageReply.model_json_schema()},
    }
    contract = model_contract(GodDecision, context_from_snapshot)
    for node in contract.model_json_schema()["$defs"].values():
        assert "target_schema_hash" not in node.get("properties", {})
    repaired = contract.model_validate({
        "action": "repair_output",
        "content_markdown": "repair",
        "rationale": "format",
        "output": {"content_markdown": "ok"},
    }).model_dump()
    assert repaired["target_schema_hash"] == expected_hash

    # Case 2: target_schema_name is present while target_schema_hash is empty.
    context_from_name = {
        "arbitration_request": {
            "arbitration_id": "arb-2",
            "snapshot_hash": "snap-2",
            "target_schema_hash": "",
            "target_schema_name": "MessageReply",
        },
    }
    contract_by_name = model_contract(GodDecision, context_from_name)
    repaired2 = contract_by_name.model_validate({
        "action": "repair_output",
        "content_markdown": "repair",
        "rationale": "format",
        "output": {"content_markdown": "ok"},
    }).model_dump()
    assert repaired2["target_schema_hash"] == expected_hash

    # Case 3: no target schema source at all -> do not strip target_schema_hash from schema.
    context_missing = {
        "arbitration_request": {"arbitration_id": "arb-3", "snapshot_hash": "snap-3", "target_schema_hash": ""},
    }
    contract_unstripped = model_contract(GodDecision, context_missing)
    repair_def = contract_unstripped.model_json_schema()["$defs"]["RepairOutputDecision"]
    assert "target_schema_hash" in repair_def["properties"]


def test_gateway_evidence_utf8_pagination_preserves_chinese_and_skips_rehash(tmp_path, monkeypatch):
    store = Store(tmp_path)
    project = store.start_project(store.create_project({"client_request_id": "gw-utf8", "topic": "utf8", "mode": "demo"})["id"])
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(project["id"], project["deadline_at"])
    gateway = ToolGateway(store, control, None)
    try:
        token = gateway.register(
            research_id=project["id"], role="verify", agent_id="line-01/verify",
            line_id="line-01", control_generation=1, task_id="task",
            execution_id="exec-utf8", conversation_id="conv-utf8",
        )
        # 50000 Chinese chars = 150000 UTF-8 bytes (> 128 KiB, and 131072 % 3 == 2 so page 1 splits mid-char!).
        text = "中文测试字符" * 8334
        source = tmp_path / "chinese.txt"
        source.write_text(text, encoding="utf-8")
        artifact = store.register_artifact(project["id"], source, "text/plain", line_id="line-01")

        digest_calls = 0
        real_file_digest = hashlib.file_digest

        def counting_digest(*args, **kwargs):
            nonlocal digest_calls
            digest_calls += 1
            return real_file_digest(*args, **kwargs)

        monkeypatch.setattr(hashlib, "file_digest", counting_digest)

        collected = []
        offset = 0
        pages = 0
        while offset < artifact["size_bytes"]:
            page = gateway.call(token, {"name": "read_research_evidence", "arguments": {"artifact_id": artifact["id"], "offset": offset}})
            assert "\ufffd" not in page["text"]
            collected.append(page["text"])
            assert page["next_offset"] > offset
            offset = page["next_offset"]
            pages += 1

        assert pages >= 2
        assert "".join(collected) == text
        assert digest_calls == 1
    finally:
        gateway.close()
        control.close()


def test_gateway_stream_records_lock_protected_under_concurrency(tmp_path):
    store = Store(tmp_path)
    project = store.start_project(store.create_project({"client_request_id": "gw-stream", "topic": "stream", "mode": "demo"})["id"])
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(project["id"], project["deadline_at"])
    gateway = ToolGateway(store, control, None)
    assert hasattr(gateway, "stream_lock")
    store.create_conversation(project["id"], "conv-race", title="Stream lock test")
    try:
        token = gateway.register(
            research_id=project["id"], role="exploration", agent_id="line-01/exploration",
            line_id="line-01", control_generation=1, task_id="task",
            execution_id="exec-race", conversation_id="conv-race",
        )

        def send(stream_idx):
            gateway.call(token, {
                "name": "record_stream_event",
                "arguments": {
                    "stream_id": f"s-{stream_idx}",
                    "cursor": 1,
                    "chunk": {"type": "text-delta", "text": f'{{"content_markdown":"msg-{stream_idx}"}}'},
                },
            })
            gateway.last_message(token)

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(send, range(24)))

        with gateway.lock:
            records = gateway.capabilities[token]["stream_records"]
        assert len(records) == 24
        gateway.revoke(token, interrupted=True)
    finally:
        gateway.close()
        control.close()


def test_gateway_ignores_connection_aborted_when_writing_response(tmp_path):
    store = Store(tmp_path)
    project = store.start_project(store.create_project({"client_request_id": "gw-abort", "topic": "abort", "mode": "demo"})["id"])
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(project["id"], project["deadline_at"])
    gateway = ToolGateway(store, control, None)
    try:
        handler_cls = gateway.server.RequestHandlerClass
        handler = handler_cls.__new__(handler_cls)
        handler.path = "/tool"
        handler.headers = {"Content-Length": "2", "Authorization": "Bearer invalid"}
        handler.rfile = io.BytesIO(b"{}")
        handler.send_response = lambda *args: None
        handler.send_header = lambda *args: None
        handler.end_headers = lambda: None
        handler.wfile = SimpleNamespace(write=lambda _body: (_ for _ in ()).throw(ConnectionAbortedError("aborted")))
        handler.do_POST()
    finally:
        gateway.close()
        control.close()


def test_inputs_binary_read_emits_audit_and_caches_unchanged_pages(tmp_path, monkeypatch):
    root = tmp_path / "human-inputs"
    root.mkdir()
    store = Store(tmp_path / "managed")
    project = store.start_project(store.create_project({
        "client_request_id": "inputs-cache", "topic": "inputs", "mode": "demo", "workspace_path": str(root),
    })["id"])
    binary_path = root / "weights.bin"
    payload = bytes(range(256)) * 400  # 102,400 bytes -> 4 binary pages
    binary_path.write_bytes(payload)

    progress_calls = 0

    def counting_progress():
        nonlocal progress_calls
        progress_calls += 1
        return True

    context = {"line_id": "line-01", "agent_id": "line-01/exploration", "task_id": "task-1"}
    inputs = ResearchInputs(store, project["id"], context, counting_progress)

    register_calls = 0
    real_register = store.register_artifact

    def counting_register(*args, **kwargs):
        nonlocal register_calls
        register_calls += 1
        return real_register(*args, **kwargs)

    monkeypatch.setattr(store, "register_artifact", counting_register)

    page1 = inputs.read("weights.bin", offset=0)
    page2 = inputs.read("weights.bin", offset=page1["next_offset"])
    # New ResearchInputs instance (like ToolGateway creates per call) also reuses cached artifact.
    inputs2 = ResearchInputs(store, project["id"], context, counting_progress)
    page3 = inputs2.read("weights.bin", offset=page2["next_offset"])

    assert page1["encoding"] == "base64"
    assert page1["artifact_id"] == page2["artifact_id"] == page3["artifact_id"]
    assert register_calls == 1

    events = [e for e in store.events(project["id"]) if e["type"] == "research.input_read"]
    assert len(events) == 3
    assert events[0]["payload"]["read_bytes"] > 0

    # Changing the input file invalidates the cache and registers a new artifact.
    new_payload = b"\x00\xff" * 100
    binary_path.write_bytes(new_payload)
    os.utime(binary_path, ns=(time.time_ns() + 1_000_000, time.time_ns() + 1_000_000))
    page4 = inputs2.read("weights.bin", offset=0)
    assert page4["artifact_id"] != page1["artifact_id"]
    assert register_calls == 2


def test_inputs_copy_loop_throttles_progress_checks(tmp_path, monkeypatch):
    root = tmp_path / "human-inputs"
    root.mkdir()
    store = Store(tmp_path / "managed")
    project = store.start_project(store.create_project({
        "client_request_id": "inputs-throttle", "topic": "throttle", "mode": "demo", "workspace_path": str(root),
    })["id"])
    # 3.5 MiB -> 4 chunks of 1 MiB, all within < 0.5s.
    (root / "big.txt").write_bytes(b"a" * (3 * 1024 * 1024 + 512 * 1024))
    progress_calls = 0

    def counting_progress():
        nonlocal progress_calls
        progress_calls += 1
        return True

    inputs = ResearchInputs(store, project["id"], {"line_id": "line-01", "agent_id": "a", "task_id": "t"}, counting_progress)
    inputs.read("big.txt", offset=0)
    # Only pre-copy and post-copy checks (2), not per 1 MiB chunk (which would be 6).
    assert progress_calls == 2


@pytest.mark.asyncio
async def test_runner_http_and_control_distinguish_resource_conflict_and_permission_error(tmp_path, monkeypatch):
    def op_conflict(payload):
        raise ResourceConflict("轻量计算内存当前繁忙")

    def op_denied(payload):
        raise PermissionError("Execution identity binding mismatch")

    def op_invalid(payload):
        raise ValueError("Unknown light CPU operation")

    app_conflict = create_runner_app(supervisor=SimpleNamespace(light_cpu_operation=op_conflict, run_light_cpu=op_conflict))
    app_denied = create_runner_app(supervisor=SimpleNamespace(light_cpu_operation=op_denied, run_light_cpu=op_denied))
    app_invalid = create_runner_app(supervisor=SimpleNamespace(light_cpu_operation=op_invalid, run_light_cpu=op_invalid))

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app_conflict), base_url="http://127.0.0.1") as client:
        resp = await client.post("/light-cpu-operation", json={})
        assert resp.status_code in {409, 503}
        assert resp.json()["retryable"] is True
        assert resp.json()["code"] == "resource_conflict"

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app_denied), base_url="http://127.0.0.1") as client:
        resp = await client.post("/light-cpu-operation", json={})
        assert resp.status_code == 403
        assert resp.json()["retryable"] is False

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app_invalid), base_url="http://127.0.0.1") as client:
        resp = await client.post("/light-cpu-operation", json={})
        assert resp.status_code == 409
        assert resp.json()["retryable"] is False

    # Verify control._request() + ToolGateway HTTP status mapping end-to-end.
    import backend.runtime.control as control_mod

    store = Store(tmp_path)
    project = store.start_project(store.create_project({"client_request_id": "http-map", "topic": "map", "mode": "demo"})["id"])
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(project["id"], project["deadline_at"])

    def fake_urlopen(req, timeout=2):
        mode = getattr(fake_urlopen, "mode", "conflict")
        if mode == "conflict":
            raise urllib.error.HTTPError(
                req.full_url, 409, "Conflict", {},
                io.BytesIO(json.dumps({"code": "resource_conflict", "retryable": True, "message": "busy"}).encode()),
            )
        raise urllib.error.HTTPError(
            req.full_url, 403, "Forbidden", {},
            io.BytesIO(json.dumps({"code": "permission_denied", "message": "denied"}).encode()),
        )

    monkeypatch.setattr(control_mod.urllib.request, "urlopen", fake_urlopen)
    with pytest.raises(ControlUnavailable) as caught_conflict:
        ControlClient("http://127.0.0.1:1")._post("/light-cpu-operation", {})
    assert retryable_failure(caught_conflict.value) is not None

    fake_urlopen.mode = "forbidden"
    with pytest.raises(PermissionError):
        ControlClient("http://127.0.0.1:1")._post("/light-cpu-operation", {})


def test_light_cpu_dsh_child_rejects_oversized_result_json(tmp_path):
    oversized = tmp_path / "result.json"
    oversized.write_bytes(b" " * (MAX_RESULT_JSON_BYTES + 1))
    with pytest.raises(ValueError, match="exceeds maximum allowed size"):
        read_bounded_result_text(oversized)

    # Also verify DshLightCpuProtocol._publish rejects oversized result.json as execution_failed without reading it.
    store = Store(tmp_path / "store")
    project = store.start_project(store.create_project({
        "client_request_id": "oversized-result", "topic": "oversized", "mode": "demo", "max_runtime_seconds": 120,
    })["id"])
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(project["id"], project["deadline_at"])
    store.put("agent", project["id"] + ":line-01/implementation", {"role": "implementation"}, project["id"])
    resources = ResourceService(store.path, control, {
        "cpu_cores": 4, "memory_total_bytes": 2 * 1024**3,
        "memory_available_bytes": 2 * 1024**3, "gpus": [],
    })
    service = LightCpuService(tmp_path / "store", control, resources, "runner", "gen", owns_runner_lock=True)
    try:
        base = {
            "research_id": project["id"], "agent_id": "line-01/implementation", "role": "implementation",
            "line_id": "line-01", "execution_id": "exec-oversized", "control_generation": 1,
            "code": "result = 1", "evidence_ids": [], "operation": "prepare", "launch_token": "tok-1",
        }
        service.operation(base)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if service.operation({**base, "operation": "status"})["state"] == "prepared":
                break
            time.sleep(0.02)
        claim = service.operation({**base, "operation": "claim"})
        (Path(claim["spawn"]["cwd"]) / "result.json").write_bytes(b"{}" + b" " * MAX_RESULT_JSON_BYTES)
        service.operation({**base, "operation": "complete", "exit_code": 0, "process_tree_exited": True})
        deadline = time.monotonic() + 5
        done = None
        while time.monotonic() < deadline:
            status = service.operation({**base, "operation": "status"})
            if status["result_ready"]:
                done = status
                break
            time.sleep(0.02)
        assert done is not None
        assert done["state"] == "execution_failed"
        assert "exceeds maximum allowed size" in done["result"]["error"]
    finally:
        service.close()
        control.close()


@pytest.mark.skipif(os.name != "nt", reason="Windows Job handle rights contract")
def test_light_cpu_dsh_child_job_handle_cannot_lift_memory_limit(tmp_path):
    import subprocess
    import sys
    import psutil

    inputs = tmp_path / "inputs.json"
    inputs.write_text(json.dumps({"evidence": {}, "workspace_dir": str(tmp_path), "data_dir": None}), encoding="utf-8")
    (tmp_path / "analysis.py").write_text(
        "import ctypes\n"
        "from backend.runtime import light_cpu_dsh_child as bootstrap, win_job\n"
        "limits = win_job.query_extended_limits(bootstrap._job_handle)\n"
        "limits.JobMemoryLimit = 1024 * 1024 * 1024\n"
        "ok = win_job.kernel.SetInformationJobObject(bootstrap._job_handle, win_job.JobObjectExtendedLimitInformation, ctypes.byref(limits), ctypes.sizeof(limits))\n"
        "err = ctypes.get_last_error()\n"
        "result = {'set_ok': bool(ok), 'err': err}\n",
        encoding="utf-8",
    )
    import shutil
    shutil.copyfile(Path(__file__).resolve().parents[2] / "backend/runtime/light_cpu_child.py", tmp_path / "run_numeric.py")
    spec_path = tmp_path / "dsh-context.json"
    spec_path.write_text(json.dumps({
        "execution_id": "job-rights-test", "launch_token": "tok", "deadline_at": time.time() + 15,
        "parent_pid": os.getpid(), "parent_create_time": psutil.Process().create_time(),
        "memory_bytes": 512 * 1024 * 1024, "cpu_cores": 1,
        "inputs_path": str(inputs), "result_path": str(tmp_path / "result.json"),
        "identity_path": str(tmp_path / "bootstrap.receipt.json"),
        "gate_path": str(tmp_path / "launch-gate.json"),
        "cancel_path": str(tmp_path / "cancel.json"),
        "claim_path": str(tmp_path / "bootstrap.claim"),
    }), encoding="utf-8")
    (tmp_path / "launch-gate.json").write_text(json.dumps({"launch_token": "tok"}), encoding="utf-8")
    root = str(Path(__file__).resolve().parents[2])
    driver = (
        f"import sys; sys.path.insert(0, {root!r}); "
        "from backend.runtime import light_cpu_dsh_child as child; "
        f"raise SystemExit(child.main([{str(spec_path)!r}]))"
    )
    proc = subprocess.run([sys.executable, "-c", driver], cwd=tmp_path, capture_output=True, timeout=10)
    assert proc.returncode == 0
    result = json.loads((tmp_path / "result.json").read_text(encoding="utf-8"))["result"]
    assert result["set_ok"] is False
    assert result["err"] == 5  # ERROR_ACCESS_DENIED
