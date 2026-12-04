import json
import threading

import pytest

from backend.adapters.gateway import ToolGateway
from backend.persistence.store import Store
from backend.runtime.control import ControlSupervisor
from backend.services.credentials import redact, redact_value


def test_redact_plain_json_and_python_code_without_corrupting_delimiters():
    assert redact("api_key=abc") == "api_key=[REDACTED]"
    assert redact("Authorization: Bearer xyz") == "Authorization: Bearer [REDACTED]"
    assert redact("api_key=sk-secret", secret="sk-secret") == "api_key=[REDACTED]"
    assert redact("Authorization: Bearer sk-secret", secret="sk-secret") == "Authorization: Bearer [REDACTED]"

    json_text = '{"api_key": "sk-secret", "x-api-key": "sk-2", "Authorization": "Bearer tok"}'
    redacted_json = redact(json_text, secret="sk-secret")
    assert json.loads(redacted_json) == {
        "api_key": "[REDACTED]",
        "x-api-key": "[REDACTED]",
        "Authorization": "Bearer [REDACTED]",
    }

    assert redact("{'api_key': 'sk-123'}") == "{'api_key': '[REDACTED]'}"

    code = 'client(api_key=os.getenv("KEY"))'
    redacted_code = redact(code)
    assert "os.getenv" not in redacted_code
    assert redacted_code.endswith('"KEY"))')
    assert json.loads(redact(json.dumps({"code": code}))) == {"code": redacted_code}


def test_redact_value_traverses_structures_and_preserves_scalars():
    payload = {
        "count": 3,
        "ratio": 0.5,
        "ok": True,
        "missing": None,
        "items": ["api_key=abc", ("Authorization: Bearer tok", 42, False)],
        "cap-key": "token=cap-123 secret=sec-999",
    }
    redacted = redact_value(payload, "sec-999", replacements=(("cap-123", "[CAPABILITY]"), ("", "ignored")))
    assert redacted["count"] == 3 and isinstance(redacted["count"], int)
    assert redacted["ratio"] == 0.5
    assert redacted["ok"] is True
    assert redacted["missing"] is None
    assert redacted["items"][0] == "api_key=[REDACTED]"
    assert isinstance(redacted["items"][1], tuple)
    assert redacted["items"][1] == ("Authorization: Bearer [REDACTED]", 42, False)
    assert redacted["cap-key"] == "token=[CAPABILITY] secret=[REDACTED]"


def test_tool_gateway_record_stream_handles_code_and_secrets_without_json_error(tmp_path):
    store = Store(tmp_path)
    project = store.create_project({"client_request_id": "redact-stream", "topic": "redact", "mode": "demo"})
    project = store.start_project(project["id"])
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(project["id"], project["deadline_at"])
    gateway = ToolGateway.__new__(ToolGateway)
    gateway.store, gateway.control, gateway.runner = store, control, None
    gateway.lock, gateway.capabilities = threading.RLock(), {}
    gateway.project = project
    secret = "sk-stream-literal-secret-987"
    try:
        store.create_conversation(project["id"], "conversation", title="Redaction stream fixture")
        token = gateway.register(
            research_id=project["id"],
            role="exploration",
            agent_id="line-01/exploration",
            line_id="line-01",
            control_generation=1,
            task_id="task",
            execution_id="execution",
            conversation_id="conversation",
            redact_secret=secret,
        )
        delta_text = (
            '{"content_markdown": "Use client(api_key=os.getenv(\\"KEY\\")) '
            f'and authorization: Bearer secret-tok and {secret}"'
            "}"
        )
        receipt = gateway.call(
            token,
            {
                "name": "record_stream_event",
                "arguments": {
                    "stream_id": 1,
                    "cursor": 1,
                    "chunk": {"type": "text-delta", "text": delta_text},
                },
            },
        )
        assert receipt["accepted"] is True
        messages = store.messages("conversation")["items"]
        assert len(messages) == 1
        content = messages[0]["content_markdown"]
        assert secret not in content
        assert "secret-tok" not in content
        assert "os.getenv" not in content
        assert "authorization: Bearer [REDACTED]" in content
    finally:
        control.close()


def test_sdk_wire_result_redacted_after_json_loads_preserves_structure():
    secret = "sk-sdk-secret-456"
    capability = "cap-sdk-token-789"
    wire_obj = {
        "type": "result",
        "final_response": json.dumps(
            {
                "content_markdown": f"call(api_key=foo) with {secret} and {capability}",
                "headers": {"x-api-key": "sk-inline"},
            }
        ),
        "meta": {"ok": True, "tokens": 12},
    }
    raw_line = (json.dumps(wire_obj) + "\n").encode("utf-8")
    parsed = json.loads(raw_line.decode("utf-8", errors="replace"))
    redacted = redact_value(parsed, secret, replacements=((capability, "[CAPABILITY]"),))

    assert redacted["type"] == "result"
    assert redacted["meta"] == {"ok": True, "tokens": 12}
    inner = json.loads(redacted["final_response"])
    assert inner["content_markdown"] == "call(api_key=[REDACTED]) with [REDACTED] and [CAPABILITY]"
    assert inner["headers"] == {"x-api-key": "[REDACTED]"}
