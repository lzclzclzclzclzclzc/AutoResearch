"""Disposable, supervised owner of an official full-profile SDK runtime.

Only a stdin pipe contains the credential. stdout contains public SDK events.
No SDK private process internals or invented cancellation APIs are used.
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
from pathlib import Path

import psutil

from backend.adapters.model_errors import classify_model_failure
from backend.adapters.runtime_diagnostics import diagnostic_message, exception_diagnostics
from backend.adapters.token_limits import SEARCH_OUTPUT_TOKENS, output_tokens, truncated_output_error


# Ordinary research roles use gateway tools. Watch Dog uses the full native
# SDK profile to investigate and repair local state.
DISABLED_ROWS = ["tool-bash", "tool-pwsh", "tool-jobs", "tool-fs", "tool-fs-search",
    "tool-working-directory", "tool-subagent", "tool-subagent-fork", "tool-subagent-control",
    "tool-subagent-list-agents", "tool-workflow", "workflow-ptc", "ptc-runtime",
    "tool-plugin-manager", "tool-skill", "skill-filesystem", "agent-instructions",
    "tool-goal", "goal-round-driver", "workspace-dependencies", "skill-office",
    "session-log-deepseek", "session-telemetry-otel"]


def policy_text(role=None):
    rows = DISABLED_ROWS
    if role == "watchdog":
        rows = ["session-log-deepseek", "session-telemetry-otel"]
    return ("\n".join(f"- id: {row}\n  disabled: true" for row in rows)
        + f"\n- id: web-search-deepseek\n  config:\n    maxTokens: {SEARCH_OUTPUT_TOKENS}\n")


def emit(value):
    # The SDK may replace stdout's encoding. ASCII wire JSON roundtrips Unicode
    # independently of that process-wide setting, while the parent decodes JSON.
    print(json.dumps(value, ensure_ascii=True, default=str), flush=True)


def contain_windows_runtime():
    """Self-owned, non-inheritable Job closes if this owner is killed.

    The SDK starts only after assignment, so every future native runtime/tool
    descendant joins the Job and cannot survive the owner's abrupt death.
    """
    if os.name != "nt":
        return None
    import ctypes
    from ctypes import wintypes
    from backend.runtime.processes import EXTENDED_LIMIT, kernel
    kernel.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
    kernel.AssignProcessToJobObject.restype = wintypes.BOOL
    job = kernel.CreateJobObjectW(None, None)
    limits = EXTENDED_LIMIT()
    limits.BasicLimitInformation.LimitFlags = 0x2000
    if not job or not kernel.SetInformationJobObject(job, 9, ctypes.byref(limits), ctypes.sizeof(limits)):
        raise RuntimeError("Cannot create runtime containment Job")
    if not kernel.AssignProcessToJobObject(job, ctypes.c_void_p(-1)):
        kernel.CloseHandle(job)
        raise RuntimeError("Cannot contain runtime owner in Windows Job")
    return job  # OS closes it on owner death. Never inherited by descendants.


def main():
    payload, secret, phase = {}, None, "read_payload"
    native_start_attempted = False
    stop = threading.Event()
    def stage(value):
        nonlocal phase
        phase = value
        emit({"type": "runtime_phase", "phase": value})
    def watchdog():
        until = time.monotonic() + payload["timeout"]
        while not stop.wait(0.3):
            try:
                parent_alive = abs(psutil.Process(payload["parent_pid"]).create_time() - payload["parent_create_time"]) < 0.1
            except psutil.NoSuchProcess:
                parent_alive = False
            if not parent_alive or time.monotonic() >= until:
                for child in psutil.Process().children(recursive=True):
                    try:
                        child.kill()
                    except psutil.NoSuchProcess:
                        pass
                os._exit(75)
    try:
        payload = json.loads(sys.stdin.readline())
        secret = payload.pop("api_key")
        stage("prepare_profile")
        patch = Path(payload["home"]) / "autoresearch-policy.patch.yml"
        content = policy_text(payload.get("role"))
        if payload.get("plugin_entry"):
            entry = Path(payload["plugin_entry"]).resolve().as_posix().replace("'", "''")
            content += f"- insert:\n    - id: autoresearch-tools\n      name: '{entry}'\n"
        patch.write_text(content, encoding="utf-8")
        threading.Thread(target=watchdog, daemon=True).start()
        stage("contain_runtime")
        if payload.get("runtime_job_name"):
            from backend.adapters.runtime_job import attach_runtime_job
            attach_runtime_job(payload["runtime_job_name"])
            job_handle = None
        else:
            job_handle = contain_windows_runtime()
        if payload.get("runtime_protocol") == 1:
            emit({"type": "runtime_ready", "execution_attempt_id": payload["execution_attempt_id"]})
            start = json.loads(sys.stdin.readline())
            if start != {"type": "runtime_start", "execution_attempt_id": payload["execution_attempt_id"]}:
                raise RuntimeError("Invalid SDK runtime start authorization")
        stage("load_sdk")
        from deepseek_harness import DeepSeekHarness
        stage("start_runtime")
        native_start_attempted = True
        with DeepSeekHarness(profile="sdk", dsh_home=payload["home"], cwd=payload["workspace"],
                dsh_bin=payload.get("dsh_bin"),
                patches=(str(patch.resolve()),), provider="deepseek-official", model=payload["model"],
                base_url=payload["base_url"], api_key=secret, request_timeout_seconds=payload["timeout"],
                max_tokens=output_tokens(payload.get("auxiliary", False), payload.get("max_output_tokens")),
                **({"reasoning_effort": "off"} if payload.get("auxiliary") else {}),
                env={"AUTORESEARCH_TOOL_GATEWAY": payload.get("gateway_url", ""),
                     "AUTORESEARCH_TOOL_CAPABILITY": payload.get("gateway_token", ""), "AUTORESEARCH_ROLE": payload.get("role", ""),
                     "AUTORESEARCH_HAS_INPUTS": "1" if payload.get("has_inputs") else "0",
                     "AUTORESEARCH_PRIVATE_TURN": "1" if payload.get("auxiliary") else "0",
                     **({"DSH_PERMISSION_MODE": "danger-full-access",
                         "AUTORESEARCH_WATCHDOG_DATA_DIR": payload.get("data_dir", ""),
                         "AUTORESEARCH_WATCHDOG_REPO_ROOT": payload.get("repo_root", ""),
                         "AUTORESEARCH_WATCHDOG_INPUT_DIR": payload.get("input_dir", ""),
                         "AUTORESEARCH_WATCHDOG_WORKSPACE": payload.get("workspace", "")}
                        if payload.get("role") == "watchdog" else {})},
                shutdown_timeout_seconds=1.0) as harness:
            stage("resume_session" if payload["resume"] else "start_session")
            session = harness.resume_session(payload["session_id"]) if payload["resume"] else harness.start_session(payload["session_id"])
            def notification(item):
                emit({"type": "notification", "method": item.method, "payload": item.payload})
            stage("run_turn")
            result = session.run(payload["prompt"], on_notification=notification)
            stage("close_runtime")
        stage("read_result")
        if result.finish_reason == "max-tokens":
            emit({"type": "error", **truncated_output_error()})
            return 1
        if result.finish_reason != "completed":
            emit({"type": "error", **classify_model_failure(result.events)})
            return 1
        emit({"type": "result", "final_response": result.final_response,
              "finish_reason": result.finish_reason, "actual_model": "unknown"})
    except Exception as error:
        # Preserve useful public SDK diagnostics, excluding credentials, prompts,
        # URL access parameters, locals and arbitrary exception.data objects.
        if isinstance(error, TimeoutError):
            failure = classify_model_failure([{"type": "finish", "reason": {"kind": "error", "failure": {"code": "TIMEOUT"}}}])
        else:
            failure = {"code": "dsh_runtime_error", "message": "DSH 运行时异常。",
                "http_status": None, "provider_error_code": None}
        private = (secret, payload.get("gateway_token"), payload.get("prompt")) if isinstance(payload, dict) else (secret,)
        details = exception_diagnostics(error, phase, private)
        failure.update(diagnostics=details, message=diagnostic_message(failure["message"], details))
        if isinstance(payload, dict) and payload.get("runtime_protocol") == 1:
            failure.update(runtime_never_started=not native_start_attempted,
                execution_attempt_id=payload.get("execution_attempt_id"))
        emit({"type": "error", **failure})
        return 1
    finally:
        stop.set()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
