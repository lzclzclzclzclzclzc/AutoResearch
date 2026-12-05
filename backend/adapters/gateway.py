"""Capability-scoped research tools; model tools never receive service secrets."""
from __future__ import annotations

import codecs
import json
import hashlib
import os
import re
import secrets
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from packages.contracts.research import digest
from backend.adapters.inputs import InputAccessError, ResearchInputs
from backend.persistence.resilience import is_storage_busy
from backend.runtime.light_cpu import validate_numeric_code


class ResearchToolArgumentError(ValueError):
    """Only deliberately public validation errors may be returned to a model."""


_JSON_ESCAPES = {'"': '"', "\\": "\\", "/": "/", "b": "\b", "f": "\f", "n": "\n", "r": "\r", "t": "\t"}
_JSON_WHITESPACE = " \t\n\r"


def _decode_json_string(text: str, index: int) -> tuple[str, int, bool]:
    """Decode a JSON string starting right after its opening quote."""
    result: list[str] = []
    length = len(text)
    while index < length:
        value = text[index]
        if value == '"':
            return "".join(result), index + 1, True
        if value != "\\":
            result.append(value)
            index += 1
            continue
        if index + 1 >= length:
            break
        escaped = text[index + 1]
        if escaped in _JSON_ESCAPES:
            result.append(_JSON_ESCAPES[escaped])
            index += 2
        elif escaped == "u":
            if index + 6 > length:
                break
            try:
                point = int(text[index + 2:index + 6], 16)
            except ValueError:
                break
            index += 6
            if 0xD800 <= point <= 0xDBFF:
                if index + 6 > length or text[index:index + 2] != "\\u":
                    break
                try:
                    low = int(text[index + 2:index + 6], 16)
                except ValueError:
                    break
                if not 0xDC00 <= low <= 0xDFFF:
                    break
                point = 0x10000 + (point - 0xD800) * 0x400 + low - 0xDC00
                index += 6
            result.append(chr(point) if not 0xDC00 <= point <= 0xDFFF else "\ufffd")
        else:
            break
    return "".join(result), index, False


def _skip_json_string(text: str, index: int) -> int:
    """Advance past a JSON string literal starting after its opening quote."""
    length = len(text)
    while index < length:
        value = text[index]
        if value == "\\":
            if index + 1 >= length:
                return length
            index += 2
        elif value == '"':
            return index + 1
        else:
            index += 1
    return length


def visible_markdown(raw: str) -> str:
    """Decode only actually received characters of a top-level JSON content_markdown value."""
    stripped = raw.lstrip()
    if not stripped:
        return ""
    if not stripped.startswith("{"):
        return raw

    length = len(raw)
    index = length - len(stripped)
    depth = 0
    expect_key = False

    while index < length:
        value = raw[index]
        if value == '"':
            if depth == 1 and expect_key:
                key, next_index, closed = _decode_json_string(raw, index + 1)
                if not closed:
                    return ""
                expect_key = False
                index = next_index
                if key == "content_markdown":
                    while index < length and raw[index] in _JSON_WHITESPACE:
                        index += 1
                    if index < length and raw[index] == ":":
                        index += 1
                        while index < length and raw[index] in _JSON_WHITESPACE:
                            index += 1
                        if index < length and raw[index] == '"':
                            decoded, _, _ = _decode_json_string(raw, index + 1)
                            return decoded
                        if index >= length:
                            return ""
                continue
            index = _skip_json_string(raw, index + 1)
            continue

        if value in "{[":
            depth += 1
            expect_key = depth == 1 and value == "{"
        elif value in "}]":
            depth -= 1
            if depth <= 0:
                return ""
            expect_key = False
        elif value == "," and depth == 1:
            expect_key = True
        elif value == ":" and depth == 1:
            expect_key = False
        index += 1

    return ""


class ToolGateway:
    EVIDENCE_PAGE_BYTES = 128 * 1024

    def __init__(self, store, control, runner):
        self.store, self.control, self.runner = store, control, runner
        self.capabilities = {}
        self.lock = threading.RLock()
        self.stream_lock = threading.RLock()
        self._verified_evidence = set()
        gateway = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                try:
                    if self.path != "/tool":
                        raise ValueError("Unknown tool endpoint")
                    length = int(self.headers.get("Content-Length", "0"))
                    if length <= 0 or length > 1024 * 1024:
                        raise ValueError("Invalid tool payload")
                    capability = self.headers.get("Authorization", "").removeprefix("Bearer ")
                    payload = json.loads(self.rfile.read(length))
                    result = gateway.call(capability, payload)
                    body, status = json.dumps(result, ensure_ascii=False).encode(), 200
                except Exception as error:
                    from backend.runtime.control import ControlUnavailable
                    busy = is_storage_busy(error)
                    unavailable = isinstance(error, ControlUnavailable) and error.code == "control_unavailable"
                    status = 503 if busy or unavailable else 403 if isinstance(error, PermissionError) else 422
                    body = json.dumps({"code": "storage_busy" if busy else "local_service_unavailable" if unavailable else "research_input_unavailable" if isinstance(error, InputAccessError) else "tool_rejected",
                        "message": "研究记录暂时忙，使用同一请求重试" if busy else "本机控制服务暂时不可用，稍后重试" if unavailable else error.public_message if isinstance(error, InputAccessError) else str(error) if isinstance(error, ResearchToolArgumentError) else "科研工具请求未获授权或参数无效",
                        "retryable": busy or unavailable}, ensure_ascii=False).encode()
                try:
                    self.send_response(status)
                    self.send_header("Content-Type", "application/json; charset=utf-8")
                    self.send_header("Content-Length", str(len(body)))
                    if status == 503:
                        self.send_header("Retry-After", "1")
                    self.end_headers()
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                    pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.server.server_port}/tool"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True, name="research-tools")
        self.thread.start()

    def register(self, **context):
        token = secrets.token_urlsafe(32)
        with self.lock:
            self.capabilities[token] = context
        return token

    def _stream_lock(self):
        return getattr(self, "stream_lock", self.lock)

    def _verify_evidence_file(self, handle, path, expected_sha256, expected_size=None):
        stat_info = os.fstat(handle.fileno())
        if expected_size is not None and stat_info.st_size != expected_size:
            raise PermissionError("Evidence integrity check failed")
        cache_key = (
            str(path),
            stat_info.st_ino,
            stat_info.st_size,
            stat_info.st_mtime_ns,
            getattr(stat_info, "st_ctime_ns", 0),
            expected_sha256,
        )
        with self.lock:
            verified = getattr(self, "_verified_evidence", None)
            if verified is None:
                verified = set()
                self._verified_evidence = verified
            if cache_key in verified:
                return
        if hashlib.file_digest(handle, "sha256").hexdigest() != expected_sha256:
            raise PermissionError("Evidence integrity check failed")
        with self.lock:
            self._verified_evidence.add(cache_key)

    @staticmethod
    def _decode_utf8_page(content, offset, total_bytes):
        decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        text = decoder.decode(content, final=offset + len(content) >= total_bytes)
        used = len(content) - len(decoder.getstate()[0])
        if used == 0 and content:
            decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
            text = decoder.decode(content, final=True)
            used = len(content)
        return text, used

    def revoke(self, token, interrupted=False):
        with self.lock:
            context = self.capabilities.pop(token, None)
        if context and interrupted:
            with self._stream_lock():
                streams = list(context.get("stream_records", {}).values())
            for stream in streams:
                if stream.get("message_id") and not stream.get("finished"):
                    self.store.complete_stream_message(stream["message_id"], stream["visible"], status="interrupted")

    def last_message(self, token):
        with self.lock:
            context = self.capabilities.get(token, {})
        with self._stream_lock():
            records = context.get("stream_records", {})
            return next((record.get("message_id") for record in reversed(list(records.values())) if record.get("message_id")), None)

    def call(self, token, payload):
        with self.lock:
            context = self.capabilities.get(token)
        name, args = payload.get("name"), payload.get("arguments", {})
        # A stop revokes new work, not the ability of the still-bound runtime
        # to observe or close its existing light execution. The service binds
        # every operation to the original execution/content/owner below.
        light_cleanup = name == "run_light_cpu" and payload.get("operation") in {
            "status", "complete", "cancel"}
        if not context or (not light_cleanup and not self.control.allows_progress(
                context["research_id"], context["control_generation"])):
            raise PermissionError("Expired execution capability")
        research_id, role, agent_id = context["research_id"], context["role"], context["agent_id"]
        if name == "record_stream_event":
            return self.record_stream(context, args)
        if role == "watchdog" and name in {"read_watchdog_state", "apply_watchdog_action"}:
            from backend.runtime.watchdog import WatchdogService
            from types import SimpleNamespace
            service = WatchdogService(SimpleNamespace(store=self.store, control=self.control, runner=self.runner))
            event = self.store.get("watchdog_event", context.get("watchdog_event_id", ""))
            if not event or event.get("research_id") != research_id or event.get("status") != "diagnosing":
                raise PermissionError("Watch Dog event is no longer open")
            if event.get("lease_token") != context.get("watchdog_lease_token"):
                raise PermissionError("Watch Dog diagnostic lease is stale")
            if name == "apply_watchdog_action":
                return service.apply(event["id"], args, context.get("watchdog_lease_token"))
            section, offset = args.get("section"), args.get("offset", 0)
            if (not isinstance(section, str) or not re.fullmatch(r"[a-z0-9_]+", section)
                    or "credential" in section.lower() or type(offset) is not int or offset < 0):
                raise ValueError("Invalid project state section or offset")
            text = json.dumps(self.store.list(section, research_id), ensure_ascii=False, sort_keys=True)
            page = text[offset:offset + 16384]
            return {"section": section, "offset": offset, "next_offset": offset + len(page), "total_length": len(text), "text": page}
        if name in {"read_watchdog_state", "apply_watchdog_action"}:
            raise PermissionError("Only Watch Dog may inspect and repair project state")
        if context.get("suppress_chat") and context.get("discussion_protocol") != 2:
            raise PermissionError("Private scheduling scores cannot use research tools")
        if role == "god":
            # God has a separate allowlist: ordinary role exclusions are unsafe
            # for a new role, especially evidence, memory and messaging tools.
            if name != "read_arbitration_context":
                raise PermissionError("God can only read its bound arbitration snapshot")
            if context.get("discussion_protocol") == 2:
                snapshot = self.store.get("discussion_finalization_snapshot", context.get("finalization_id", ""))
                if (not snapshot or snapshot["research_id"] != research_id
                        or snapshot["snapshot_hash"] != context.get("snapshot_hash")
                        or digest(snapshot["sections"]) != snapshot["snapshot_hash"]):
                    raise PermissionError("Final discussion snapshot binding mismatch")
                sections = snapshot["sections"]
                section, offset = args.get("section"), args.get("offset", 0)
                if section not in sections:
                    raise PermissionError("Section is outside the frozen final discussion")
                if type(offset) is not int or offset < 0:
                    raise ValueError("Snapshot offset must be a nonnegative integer")
                value = sections[section]
                if section.startswith("evidence:"):
                    artifact, path = self.store.artifact(value["artifact_id"])
                    if artifact["research_id"] != research_id or artifact["sha256"] != value["sha256"]:
                        raise PermissionError("Final discussion evidence binding mismatch")
                    with path.open("rb") as handle:
                        self._verify_evidence_file(handle, path, value["sha256"], value.get("size_bytes"))
                        handle.seek(offset)
                        page = handle.read(16384)
                    text, used = self._decode_utf8_page(page, offset, value["size_bytes"])
                    return {"finalization_id": snapshot["id"], "snapshot_hash": snapshot["snapshot_hash"],
                        "section": section, "sha256": value["sha256"], "offset": offset,
                        "next_offset": offset + used, "total_length": value["size_bytes"],
                        "text": text}
                text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, sort_keys=True)
                page = text[offset:offset + 16384]
                return {"finalization_id": snapshot["id"], "snapshot_hash": snapshot["snapshot_hash"],
                    "section": section, "sha256": hashlib.sha256(text.encode()).hexdigest(), "offset": offset,
                    "next_offset": offset + len(page), "total_length": len(text), "text": page}
            request = self.store.get("arbitration_request", context.get("arbitration_id", ""))
            if not request or request["research_id"] != research_id or request["snapshot_hash"] != context.get("snapshot_hash"):
                raise PermissionError("Arbitration snapshot binding mismatch")
            snapshot = self.store.get("arbitration_snapshot", request["snapshot_id"])
            if not snapshot or snapshot["research_id"] != research_id:
                raise PermissionError("Missing arbitration snapshot")
            sections = snapshot.get("sections", snapshot.get("context", {}))
            section = args.get("section")
            if section not in sections:
                raise PermissionError("Section is outside the frozen arbitration context")
            offset = args.get("offset", 0)
            if type(offset) is not int or offset < 0:
                raise ValueError("Snapshot offset must be a nonnegative integer")
            value = sections[section]
            text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, sort_keys=True)
            page = text[offset:offset + 16384]
            return {"arbitration_id": request["id"], "snapshot_hash": request["snapshot_hash"],
                "section": section, "sha256": hashlib.sha256(text.encode()).hexdigest(), "offset": offset,
                "next_offset": offset + len(page), "total_length": len(text), "text": page}
        if name == "read_arbitration_context":
            raise PermissionError("Only God may read a bound arbitration snapshot")
        if name in {"list_research_inputs", "read_research_input"}:
            if role not in {"exploration", "critic", "implementation", "verify", "boss"}:
                raise PermissionError("This role cannot read mutable human inputs")
            inputs = ResearchInputs(self.store, research_id, context,
                lambda: self.control.allows_progress(research_id, context["control_generation"]))
            if name == "list_research_inputs":
                return inputs.list(args.get("path", ""), args.get("offset", 0))
            return inputs.read(args["relative_path"], args.get("offset", 0))
        if name == "read_research_evidence":
            artifact, path = self.store.artifact(args["artifact_id"])
            if artifact["research_id"] != research_id:
                raise PermissionError("Evidence belongs to another project")
            if role == "organizer":
                raise PermissionError("Organizer receives resource metadata only")
            line_id = context.get("line_id")
            if role in {"exploration", "critic", "implementation", "verify"}:
                if not line_id or artifact.get("line_id") != line_id:
                    raise PermissionError("Raw evidence from another research line is unavailable")
            if role == "paper" and args["artifact_id"] not in context.get("permitted_artifact_ids", []):
                raise PermissionError("Report only reads its frozen evidence snapshot")
            offset = max(0, int(args.get("offset", 0)))
            with path.open("rb") as handle:
                self._verify_evidence_file(handle, path, artifact["sha256"], artifact.get("size_bytes"))
                handle.seek(offset)
                content = handle.read(self.EVIDENCE_PAGE_BYTES)
            text, used = self._decode_utf8_page(content, offset, artifact["size_bytes"])
            return {"artifact_id": artifact["id"], "sha256": artifact["sha256"], "offset": offset,
                "next_offset": offset + used, "total_bytes": artifact["size_bytes"], "text": text}
        if name == "read_shared_memory":
            if role == "organizer":
                raise PermissionError("Organizer receives scheduling metadata only")
            node_id = args.get("node_id", "")
            nodes = self.store.list("memory_node", research_id)
            selected = [n for n in nodes if n.get("node_id", "") == node_id or n.get("parent_id", "") == node_id]
            if not node_id and not selected:
                selected = [{k: n.get(k) for k in ("node_id", "parent_id", "title", "status", "memory_version")} for n in nodes]
            return {"memory_version": self.store.project(research_id)["memory_version"], "nodes": selected}
        if name == "run_light_cpu":
            if role not in {"exploration", "critic", "implementation", "verify"}:
                raise PermissionError("Role cannot run computations")
            try:
                validate_numeric_code(args["code"])
            except (SyntaxError, ValueError) as error:
                raise ResearchToolArgumentError("轻量计算 Python 语法错误：" + str(error)[:400]
                    + "。支持普通 Python，不限制导入、函数、属性或调用；文件操作须遵守工作区可写、用户数据目录只读的约束。请修正语法后重试。") from error
            call_id = payload.get("call_id")
            if not isinstance(call_id, str) or not call_id.strip():
                raise ValueError("Computation needs a stable SDK call identity")
            operation = payload.get("operation")
            if operation not in {"prepare", "status", "claim", "complete", "cancel"}:
                raise ValueError("Unknown light execution operation")
            request = {"research_id": research_id, "agent_id": agent_id, "role": role,
                "line_id": context.get("line_id"), "code": args["code"], "evidence_ids": args.get("evidence_ids", []),
                "control_generation": context["control_generation"], "parent_execution_id": context["execution_id"],
                "parent_pid": context.get("sdk_owner_pid"), "parent_create_time": context.get("sdk_owner_create_time"),
                "execution_id": context["execution_id"] + ":light:" + call_id, "operation": operation}
            for field in ("launch_token", "exit_code", "process_tree_exited", "error", "cancelled"):
                if field in payload:
                    request[field] = payload[field]
            return self.runner.light_cpu_operation(request)
        if name == "send_research_message":
            if not isinstance(payload.get("call_id"), str) or not payload["call_id"]:
                raise ValueError("Communication needs a stable SDK call identity")
            recipients = args.get("recipient_ids", [])
            if not recipients or not isinstance(args.get("content_markdown"), str) or not args["content_markdown"].strip():
                raise ValueError("Recipients and message content are required")
            topology = self.store.get("topology", research_id)
            known = {n["id"]: n["type"] for n in topology["nodes"]}
            line_id = context.get("line_id")
            for recipient in recipients:
                if recipient not in known:
                    raise PermissionError("Unknown recipient")
                own_line = bool(line_id and recipient.startswith(line_id + "/"))
                if role not in {"boss", "paper"} and not (own_line or recipient in {"boss", "organizer"}):
                    raise PermissionError("Cross-line raw communication is not authorized")
                if role == "paper" and recipient != "boss":
                    raise PermissionError("Paper communicates with Boss")
            return self.store.deliver_agent_message(context, recipients, args["content_markdown"], payload["call_id"], self.control)
        raise PermissionError("Unregistered tool")

    def record_stream(self, context, args):
        from backend.services.credentials import redact_value
        # Scheduling scores are already retained once in the SDK result trace.
        if context.get("suppress_chat"):
            return {"accepted": True, "seq": 0}
        # A wire cursor is accepted once before any cumulative buffer mutation.
        # Replayed chunks cannot corrupt the next snapshot's prefix.
        with self._stream_lock():
            chunk = redact_value(args.get("chunk", {}), context.get("redact_secret"))
            stream_id, cursor = str(args.get("stream_id")), int(args.get("cursor", 0))
            if cursor < 1:
                raise ValueError("A positive stable stream cursor is required")
            records = context.setdefault("stream_records", {})
            previous = records.get(stream_id, {"raw": "", "visible": "", "finished": False, "seen": {}, "last_cursor": 0})
            fingerprint = digest(chunk)
            duplicate = previous["seen"].get(cursor)
            if duplicate:
                if duplicate["hash"] != fingerprint:
                    raise ValueError("Same stream cursor carried different content")
                return {"accepted": True, "seq": duplicate["seq"]}
            if cursor <= previous["last_cursor"] or previous["finished"]:
                raise ValueError("Out of order or already closed stream")
            stream = {**previous, "seen": dict(previous["seen"])}
            event_seq = previous.get("event_seq", 0)
            if chunk.get("type") == "text-delta":
                stream["raw"] = previous["raw"] + chunk.get("text", "")
                visible = visible_markdown(stream["raw"])
                if visible and visible != previous["visible"] and not context.get("suppress_chat"):
                    stream["message_id"] = "stream-" + digest([context["execution_id"], stream_id])[:32]
                    message = self.store.upsert_stream_message(context["research_id"], stream["message_id"], context["conversation_id"], context["agent_id"], visible,
                        source_event_id=context["execution_id"] + ":stream:" + stream_id,
                        chunk_id=str(cursor), content_version=1, execution_id=context["execution_id"],
                        task_id=context["task_id"], line_id=context.get("line_id"), kind="discussion")
                    event_seq = message.get("latest_event_seq", message.get("event_seq", 0))
                    stream["visible"] = visible
            elif chunk.get("type") == "finish":
                if stream.get("message_id"):
                    reason = chunk.get("reason", {}).get("kind")
                    self.store.complete_stream_message(stream["message_id"], stream["visible"],
                        status="interrupted" if reason in {"error", "aborted", "max-tokens", "max_tokens", "length"} else "complete")
                stream["finished"] = True
            if chunk.get("type") != "text-delta":
                event = self.store.emit(context["research_id"], "agent.stream_event",
                    {"execution_attempt_id": context["execution_id"], "stream_id": args.get("stream_id"), "source_cursor": cursor,
                     "chunk": chunk}, agent_id=context["agent_id"],
                    conversation_id=context["conversation_id"], task_id=context["task_id"])
                event_seq = event["seq"]
            stream["event_seq"] = event_seq
            stream["seen"][cursor] = {"hash": fingerprint, "seq": event_seq}
            stream["last_cursor"] = cursor
            records[stream_id] = stream
            return {"accepted": True, "seq": event_seq}

    def close(self):
        self.server.shutdown()
        self.server.server_close()
