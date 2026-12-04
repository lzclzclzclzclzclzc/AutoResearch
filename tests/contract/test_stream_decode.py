import threading

from backend.adapters.gateway import ToolGateway, visible_markdown
from backend.persistence.store import Store
from backend.runtime.control import ControlSupervisor


def test_json_stream_decodes_only_received_visible_content():
    assert visible_markdown('{"content_markdown":"你好\\nwor') == "你好\nwor"
    assert visible_markdown('{"content_markdown":"hello\\u4f') == "hello"
    assert visible_markdown('{"content_markdown":"hello\\u4f60') == "hello你"
    assert visible_markdown('{"content_markdown":"a\\ud83d') == "a"
    assert visible_markdown('{"content_markdown":"a\\ud83d\\ude00') == "a😀"
    assert visible_markdown('{"content_markdown":"done","candidate":{"text":"hidden"}}') == "done"
    assert visible_markdown('{"candidate":') == ""
    assert visible_markdown("A real unstructured assistant sentence") == "A real unstructured assistant sentence"


def test_leading_whitespace_only_chunks_return_empty_and_do_not_hide_json():
    assert visible_markdown("") == ""
    assert visible_markdown("\n") == ""
    assert visible_markdown("  \r\n\t") == ""
    assert visible_markdown('\n  \t{"content_markdown": "Hello') == "Hello"
    assert visible_markdown("\n  plain text") == "\n  plain text"


def test_nested_content_markdown_never_hijacks_top_level_field():
    assert visible_markdown('{"end_vote": {"final_output": {"content_markdown": "nested"}}') == ""
    assert visible_markdown(
        '{"end_vote": {"final_output": {"content_markdown": "nested"}}, "content_markdown": "top-level"}'
    ) == "top-level"
    assert visible_markdown(
        '{"memory_updates": [{"content_markdown": "mem1"}], "content_markdown": "top-level"}'
    ) == "top-level"


def test_string_literal_containing_content_markdown_is_ignored():
    assert visible_markdown(
        '{"files": {"a.py": "x = \'\\"content_markdown\\": \\"fake\\"\'"}, "content_markdown": "real"}'
    ) == "real"
    assert visible_markdown(
        '{"files": {"a.py": "path\\\\"}, "content_markdown": "real"}'
    ) == "real"
    assert visible_markdown(
        '{"note": "content_markdown", "content_markdown": "real"}'
    ) == "real"
    assert visible_markdown(
        '{"embedded": "{\\"content_markdown\\": \\"fake\\"}", "content_markdown": "real"}'
    ) == "real"


def test_partial_escapes_and_surrogate_pairs_at_chunk_boundaries():
    assert visible_markdown('{"content_markdown": "line1\\') == "line1"
    assert visible_markdown('{"content_markdown": "line1\\n\\"q\\"\\t\\\\/\\b\\f\\r') == 'line1\n"q"\t\\/\b\f\r'
    assert visible_markdown('{"content_markdown": "emoji:\\ud83d\\') == "emoji:"
    assert visible_markdown('{"content_markdown": "emoji:\\ud83d\\ude') == "emoji:"
    assert visible_markdown('{"content_markdown": "emoji:\\ud83d\\ude00!') == "emoji:😀!"
    assert visible_markdown('{"\\u0063ontent_markdown": "escaped-key"}') == "escaped-key"


def test_stream_leading_whitespace_then_json_does_not_conflict(tmp_path):
    store = Store(tmp_path)
    project = store.create_project({"client_request_id": "stream-ws", "topic": "stream", "mode": "demo"})
    project = store.start_project(project["id"])
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(project["id"], project["deadline_at"])
    gateway = ToolGateway.__new__(ToolGateway)
    gateway.store, gateway.control, gateway.runner = store, control, None
    gateway.lock, gateway.capabilities = threading.RLock(), {}
    try:
        token = gateway.register(
            research_id=project["id"],
            role="exploration",
            agent_id="line-01/exploration",
            line_id="line-01",
            control_generation=1,
            task_id="task",
            execution_id="exec-ws",
            conversation_id="conv-ws",
        )
        store.create_conversation(project["id"], "conv-ws", title="Leading whitespace stream")
        for cursor, text in enumerate(["\n", '{"content_markdown": "Hello', ' world"}'], start=1):
            gateway.call(token, {
                "name": "record_stream_event",
                "arguments": {
                    "stream_id": 1,
                    "cursor": cursor,
                    "chunk": {"type": "text-delta", "text": text},
                },
            })
        items = store.messages("conv-ws")["items"]
        assert len(items) == 1
        assert items[0]["content_markdown"] == "Hello world"
    finally:
        control.close()
