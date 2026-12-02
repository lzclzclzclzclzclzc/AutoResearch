"""Bounded, redacted SDK diagnostics; never serialize locals or exception data."""
from __future__ import annotations

import json
import re
import traceback
from urllib.parse import urlsplit, urlunsplit


PHASES = {
    "spawn_owner": "启动 SDK 子进程", "register_owner": "登记 SDK 子进程",
    "send_payload": "发送执行参数", "read_payload": "读取执行参数",
    "prepare_profile": "准备插件配置", "contain_runtime": "建立进程容器",
    "load_sdk": "加载 SDK", "start_runtime": "启动运行时",
    "start_session": "创建会话", "resume_session": "恢复会话",
    "run_turn": "执行回合", "close_runtime": "关闭运行时",
    "read_result": "读取执行结果",
}
_PRIVATE = re.compile(
    r'''(?ix)["']?(?:authorization|proxy-authorization|x-api-key|api[_-]?key|'''
    r'''access[_-]?token|refresh[_-]?token|gateway[_-]?token|token|secret|password|'''
    r'''capability|cookie|set-cookie|prompt|request[_-]?body)["']?\s*[:=]\s*'''
    r'''(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|[^\r\n,;]+)''')


def safe_text(value, secrets=(), *, limit=4096, tail=False):
    if isinstance(value, bytes):
        value = value.decode("utf-8", errors="replace")
    if not isinstance(value, str):
        return ""
    # Redact before truncation, including JSON-escaped SDK exception strings.
    for secret in sorted({s for s in secrets if isinstance(s, str) and s}, key=len, reverse=True):
        variants = {secret, repr(secret)[1:-1]}
        for _ in range(2):
            variants |= {json.dumps(item, ensure_ascii=ascii_only)[1:-1]
                         for item in tuple(variants) for ascii_only in (True, False)}
        for variant in sorted(variants, key=len, reverse=True):
            value = value.replace(variant, "[REDACTED]")
    # Exception strings may contain nested JSON/repr quoting. Normalize quoting
    # for field/URL redaction; this text is for diagnostics, never wire parsing.
    for _ in range(3):
        value = re.sub(r"\\([\"'/\\])", r"\1", value)
    value = re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", value)
    value = re.sub(r"(?s)-----BEGIN [^-]*PRIVATE KEY-----.*?-----END [^-]*PRIVATE KEY-----", "[REDACTED]", value)
    value = _PRIVATE.sub("[REDACTED FIELD]", value)
    value = re.sub(r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]+", "Bearer [REDACTED]", value)
    def safe_url(match):
        try:
            url = urlsplit(match.group())
            return urlunsplit((url.scheme, url.netloc.rsplit("@", 1)[-1], url.path, "", ""))
        except ValueError:
            return "[REDACTED URL]"
    value = re.sub(r'''https?://[^\s"'<>]+''', safe_url, value, flags=re.IGNORECASE)
    value = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", value)
    if len(value) <= limit:
        return value
    return "[truncated]…" + value[-limit:] if tail else value[:limit] + "…[truncated]"


def sanitize_diagnostics(value, secrets=()):
    """Allowlist the child wire payload and apply a second redaction boundary."""
    if not isinstance(value, dict):
        return {}
    result = {}
    if isinstance(value.get("phase"), str) and value["phase"] in PHASES:
        result["phase"] = value["phase"]
    for key, limit in {"exception_type": 160, "exception_message": 4096, "stderr_tail": 4096,
                       "execution_attempt_id": 256, "session_id": 256}.items():
        if isinstance(value.get(key), str):
            result[key] = safe_text(value[key], secrets, limit=limit, tail=key == "stderr_tail")
    for key in ("owner_exit_code", "runtime_exit_code", "sdk_error_code", "errno", "winerror"):
        if type(value.get(key)) is int:
            result[key] = value[key]
    frames = value.get("traceback")
    if isinstance(frames, list):
        result["traceback"] = [{"file": safe_text(frame.get("file"), secrets, limit=180),
            "function": safe_text(frame.get("function"), secrets, limit=160), "line": frame["line"]}
            for frame in frames[-12:] if isinstance(frame, dict) and type(frame.get("line")) is int]
    causes = value.get("causes")
    if isinstance(causes, list):
        result["causes"] = [{key: safe_text(cause.get(key), secrets, limit=1024)
            for key in ("exception_type", "exception_message")} for cause in causes[:3] if isinstance(cause, dict)]
    return result


def exception_diagnostics(error, phase, secrets=()):
    def describe(exc):
        try:
            message = str(exc)
        except Exception:
            message = "Exception message unavailable"
        return {"exception_type": type(exc).__name__, "exception_message": message}
    details = {"phase": phase, **describe(error), "traceback": [
        {"file": frame.filename.replace("\\", "/").rsplit("/", 1)[-1], "line": frame.lineno, "function": frame.name}
        for frame in traceback.extract_tb(error.__traceback__, limit=-12)]}
    seen, cause, causes = {id(error)}, error, []
    while len(causes) < 3:
        cause = cause.__cause__ or (None if cause.__suppress_context__ else cause.__context__)
        if cause is None or id(cause) in seen:
            break
        seen.add(id(cause))
        causes.append(describe(cause))
    if causes:
        details["causes"] = causes
    for source, target in (("returncode", "runtime_exit_code"), ("code", "sdk_error_code"), ("errno", "errno"), ("winerror", "winerror")):
        number = getattr(error, source, None)
        if type(number) is int:
            details[target] = number
    # The pinned SDK includes native exit/stderr diagnostics in its public exception.
    message = details["exception_message"]
    match = re.search(r"(?m)^exit code: (-?\d+)\s*$", message)
    match = match or re.search(r"\bexit code: (-?\d+)\b", message)
    if match:
        details.setdefault("runtime_exit_code", int(match[1]))
    stderr = getattr(error, "stderr", None)
    if isinstance(stderr, (str, bytes)):
        details["stderr_tail"] = safe_text(stderr, secrets, tail=True)
    elif "stderr tail:\n" in message:
        details["stderr_tail"] = message.split("stderr tail:\n", 1)[1]
    return sanitize_diagnostics(details, secrets)


def diagnostic_message(message, details):
    phase = PHASES.get(details.get("phase"), details.get("phase", "未知阶段"))
    kind = details.get("exception_type", "RuntimeError")
    detail = details.get("exception_message", "").replace("\n", " ")[:500]
    return f"{message} 阶段：{phase}；异常：{kind}" + (f"；详情：{detail}" if detail else "")
