"""SDK child failures retain diagnostics without publishing credentials or prompts."""
import io
import json
import os
import sys
from types import SimpleNamespace

import psutil
import pytest

from backend.adapters import sdk_child


@pytest.mark.parametrize("broken_stage", ["start_runtime", "resume_session", "run_turn", "close_runtime"])
def test_sdk_exception_preserves_stage_type_and_safe_native_details(tmp_path, monkeypatch, capsys, broken_stage):
    secret, capability, prompt = "local-api-secret-123", "local-capability-456", "PRIVATE RESEARCH PROMPT"
    class TransportClosedError(Exception):
        pass

    def fail(stage):
        if stage == broken_stage:
            raise TransportClosedError(
                'runtime closed; exit code: 17\nstderr tail:\nplugin import failed\n'
                + secret + ' ' + capability + ' ' + prompt
                + '\nAuthorization: Bearer header-secret\n{"api_key":"json-secret"}'
                + '\nhttps://user:password@host.invalid/path?token=url-secret')

    class Harness:
        def __init__(self, **kwargs):
            pass
        def __enter__(self):
            fail("start_runtime")
            return self
        def resume_session(self, session_id):
            fail("resume_session")
            return self
        def run(self, prompt, **kwargs):
            fail("run_turn")
            return SimpleNamespace(finish_reason="completed", final_response='{}')
        def __exit__(self, *args):
            fail("close_runtime")

    payload = {"api_key": secret, "gateway_token": capability, "home": str(tmp_path),
        "workspace": str(tmp_path), "timeout": 30, "parent_pid": os.getpid(),
        "parent_create_time": psutil.Process().create_time(), "model": "local-fixture",
        "base_url": "http://127.0.0.1:1", "resume": True, "session_id": "fixture-session", "prompt": prompt}
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(payload)))
    monkeypatch.setitem(sys.modules, "deepseek_harness", SimpleNamespace(DeepSeekHarness=Harness))
    monkeypatch.setattr(sdk_child, "contain_windows_runtime", lambda: None)
    assert sdk_child.main() == 1
    wire = capsys.readouterr().out
    failure = [json.loads(line) for line in wire.splitlines() if json.loads(line).get("type") == "error"][-1]
    assert failure["code"] == "dsh_runtime_error"
    assert "diagnostics" in failure
    details = failure["diagnostics"]
    assert details["phase"] == broken_stage
    assert details["exception_type"] == "TransportClosedError"
    assert "plugin import failed" in details["exception_message"]
    assert details["runtime_exit_code"] == 17
    assert any(frame["function"] == "fail" for frame in details["traceback"])
    assert "TransportClosedError" in failure["message"]
    for private in [secret, capability, prompt, "header-secret", "json-secret", "url-secret", "user:password"]:
        assert private not in wire


def test_profile_preparation_errors_also_produce_structured_diagnostics(tmp_path, monkeypatch, capsys):
    occupied = tmp_path / "not-a-directory"
    occupied.write_text("fixture")
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({"api_key": "dummy-key", "home": str(occupied)})))
    assert sdk_child.main() == 1
    failure = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert failure["diagnostics"]["phase"] == "prepare_profile"
    assert failure["diagnostics"]["exception_type"] in {"FileNotFoundError", "NotADirectoryError"}
