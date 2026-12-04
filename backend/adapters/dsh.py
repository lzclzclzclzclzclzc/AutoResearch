from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psutil

from packages.contracts.research import digest
from backend.adapters.provider_endpoints import messages_base_url
from backend.adapters.token_limits import output_tokens, truncated_output_error
from backend.adapters.runtime_diagnostics import PHASES, diagnostic_message, exception_diagnostics, safe_text, sanitize_diagnostics
from backend.adapters.runtime_resolution import runtime_availability
from backend.persistence.resilience import is_storage_busy
from backend.runtime.recovery import execution_process_exited


class RuntimeBlocked(RuntimeError):
    def __init__(self, code: str, message: str, *, http_status=None, provider_error_code=None, diagnostics=None):
        super().__init__(message)
        self.code = code
        self.http_status = http_status
        self.provider_error_code = provider_error_code
        self.diagnostics = diagnostics or {}


class ResearchStopped(RuntimeError):
    pass


async def _read_stderr_tail(stream, tail):
    """Drain continuously without retaining unbounded native stderr in memory."""
    while chunk := await stream.read(4096):
        tail.extend(chunk)
        del tail[:-16384]


def parse_final_object(response, schema, *, finish_reason, record_repair, validate_repaired=None):
    """Repair only one missing object terminator in a normally completed reply."""
    try:
        return schema.model_validate_json(response).model_dump()
    except ValueError as original:
        raw = response.rstrip()
        if finish_reason != "completed" or not raw.lstrip().startswith("{"):
            raise
        try:
            json.loads(raw)
        except json.JSONDecodeError as syntax:
            if syntax.pos != len(raw):
                raise original
        else:
            # Valid JSON with a contract error belongs to the usual correction path.
            raise original
        audit = {"original_response": response, "method": "append_single_right_brace",
                 "adopted": False}
        try:
            candidate = json.loads(raw + "}")
            if not isinstance(candidate, dict):
                raise original
            result = schema.model_validate(candidate).model_dump()
            if validator := getattr(schema, "validate_repaired_output", None):
                validator(result)
            if validate_repaired is not None:
                validate_repaired(result)
        except ValueError as error:
            audit["validation_error"] = str(error)
            record_repair(audit)
            raise error from original
        audit["adopted"] = True
        record_repair(audit)
        return result


def kill_tree(pid: int, *, receipt: dict | None = None) -> bool:
    if receipt is not None:
        receipt.setdefault("process_tree", [])
        receipt.setdefault("process_tree_complete", False)
    try:
        parent = psutil.Process(pid)
        tree = parent.children(recursive=True) + [parent]
        if receipt is not None:
            observed = []
            for process in tree:
                try:
                    observed.append({"pid": process.pid, "pid_create_time": process.create_time()})
                except psutil.NoSuchProcess:
                    pass
            receipt["process_tree"] = observed
            # Preserve all observed identities before killing the root; partial
            # cleanup can orphan children that are no longer discoverable by it.
            receipt["process_tree_complete"] = True
        for process in reversed(tree):
            try:
                process.kill()
            except psutil.NoSuchProcess:
                pass
        _, alive = psutil.wait_procs(tree, timeout=3)
        return not alive
    except psutil.NoSuchProcess:
        if receipt is None:
            return True
        return bool(receipt.get("process_tree_complete")) and execution_process_exited(receipt)


class RuntimeMessageReader:
    """Read JSONL in chunks without StreamReader's fixed line-length limit.

    Partial messages survive the caller's periodic timeout, so stop checks can
    interrupt a slow producer without discarding bytes already received.
    """

    def __init__(self, stream):
        self.stream = stream
        self.buffer = bytearray()
        self.scan_from = 0

    async def readline(self):
        while True:
            newline = self.buffer.find(b"\n", self.scan_from)
            if newline >= 0:
                line = bytes(self.buffer[:newline + 1])
                del self.buffer[:newline + 1]
                self.scan_from = 0
                return line
            self.scan_from = len(self.buffer)
            chunk = await self.stream.read(64 * 1024)
            if not chunk:
                line = bytes(self.buffer)
                self.buffer.clear()
                self.scan_from = 0
                return line
            self.buffer.extend(chunk)


class DshRuntimeAdapter:
    """Official synchronous SDK in registered, independently killable children.

    Each instance is serialized per durable session. Separate instances admit
    parallel work up to the model semaphore. SDK homes never read the user's
    normal Harness home. The business ledger owns attempts, not the SDK.
    """

    def __init__(self, store, control, credentials, concurrency: int | None = None, runner=None):
        self.store, self.control, self.credentials = store, control, credentials
        self.root = store.data_dir / "dsh"
        self.root.mkdir(parents=True, exist_ok=True)
        self.semaphore = asyncio.Semaphore(concurrency) if concurrency is not None else None
        self.locks: dict[str, asyncio.Lock] = {}
        self.processes: dict[str, asyncio.subprocess.Process] = {}
        self.runtime_jobs = {}
        self.attached_jobs = set()
        self.exit_checks = {}
        self.runner, self.gateway = runner, None
        self.project_semaphores = {}
        self.provider_semaphores = {}

    def availability(self):
        return runtime_availability()

    def _saved_exit_evidence(self, execution_id):
        try:
            return self.get_execution(execution_id) or {}
        except Exception as error:
            if not is_storage_busy(error):
                raise
            # Process cleanup and the independent Control receipt must remain
            # available while the business ledger is temporarily locked.
            return {}

    async def _confirm_owner_exit(self, execution_id, proc, receipt, *, never_started=False):
        current = self._saved_exit_evidence(execution_id)
        if current.get("exit_confirmed") is True or current.get("exit_reconciled") is True:
            if current.get("exit_receipt"):
                receipt["exit_receipt"] = current["exit_receipt"]
            return True
        check = self.exit_checks.get(execution_id)
        if check is None:
            async def collect():
                evidence = {}
                confirmed = await self._collect_owner_exit(execution_id, proc, evidence, never_started=never_started)
                return confirmed, evidence
            check = asyncio.create_task(collect())
            self.exit_checks[execution_id] = check
        try:
            # Cancellation and the active turn share the same OS observation.
            # A cancelled waiter must not cancel the process cleanup itself.
            confirmed, evidence = await asyncio.shield(check)
            receipt.update(evidence)
            if not confirmed:
                current = self._saved_exit_evidence(execution_id)
                confirmed = current.get("exit_confirmed") is True or current.get("exit_reconciled") is True
                if confirmed and current.get("exit_receipt"):
                    receipt["exit_receipt"] = current["exit_receipt"]
            return confirmed
        finally:
            # Failed observations may be retried. Successful evidence stays
            # available until it has been persisted and the Job is released.
            if check.done() and (check.cancelled() or check.exception() is not None or not check.result()[0]):
                if self.exit_checks.get(execution_id) is check:
                    self.exit_checks.pop(execution_id, None)

    async def _collect_owner_exit(self, execution_id, proc, receipt, *, never_started=False):
        job = self.runtime_jobs.get(execution_id)
        if job is not None and execution_id in self.attached_jobs:
            # The parent retains this Job even after the owner vanishes. Unlike
            # a late process-tree snapshot, it still contains orphan descendants.
            empty = await asyncio.to_thread(job.terminate, timeout=3)
            try:
                await asyncio.wait_for(proc.wait(), 3)
            except asyncio.TimeoutError:
                return False
            # terminate() has already proved zero members while holding its
            # handle lock. Do not query a handle another cleanup may release.
            if empty:
                receipt["exit_receipt"] = {"kind": "windows_job", "execution_attempt_id": execution_id,
                    "active_processes": 0, "owner_exit_code": proc.returncode}
                return True
            return False
        if never_started:
            try:
                await asyncio.wait_for(proc.wait(), 0.2)
            except asyncio.TimeoutError:
                if getattr(proc, "returncode", None) is None and hasattr(proc, "kill"):
                    try:
                        proc.kill()
                    except ProcessLookupError:
                        pass
                try:
                    await asyncio.wait_for(proc.wait(), 3)
                except asyncio.TimeoutError:
                    return False
            receipt["exit_receipt"] = {"kind": "runtime_never_started", "execution_attempt_id": execution_id,
                "owner_exit_code": proc.returncode}
            return True
        if os.name != "nt":
            try:
                os.killpg(proc.pid, getattr(signal, "SIGKILL", 9))
            except ProcessLookupError:
                pass
            try:
                await asyncio.wait_for(proc.wait(), 3)
            except asyncio.TimeoutError:
                return False
            deadline = asyncio.get_running_loop().time() + 2.0
            while True:
                try:
                    os.killpg(proc.pid, 0)
                except ProcessLookupError:
                    break
                except OSError:
                    return False
                if asyncio.get_running_loop().time() >= deadline:
                    return False
                await asyncio.sleep(0.01)
            receipt["exit_receipt"] = {"kind": "posix_process_group", "execution_attempt_id": execution_id,
                "pgid": proc.pid, "owner_exit_code": proc.returncode}
            return True
        return await asyncio.to_thread(kill_tree, proc.pid, receipt=receipt)

    def _release_runtime_job(self, execution_id):
        check = self.exit_checks.get(execution_id)
        if check is not None and not check.done():
            check.add_done_callback(lambda _: self._release_runtime_job(execution_id))
            return
        job = self.runtime_jobs.pop(execution_id, None)
        self.attached_jobs.discard(execution_id)
        if job is not None:
            job.close()
        if check is not None:
            current = self._saved_exit_evidence(execution_id)
            if current.get("exit_confirmed") is True or current.get("exit_reconciled") is True:
                self.exit_checks.pop(execution_id, None)

    def ensure_session(self, research_id, agent_id, direction_epoch=1, profile_version="1"):
        machine = agent_id == "organizer"
        key = digest(["machine" if machine else research_id, agent_id, 1 if machine else direction_epoch, profile_version])[:32]
        home = self.root / "homes" / key
        workspace = self.root / "workspaces" / key
        home.mkdir(parents=True, exist_ok=True)
        workspace.mkdir(parents=True, exist_ok=True)
        session = self.store.get("dsh_session", key)
        if session is None:
            session = self.store.put("dsh_session", key, {"session_id": "ar-" + key, "agent_id": agent_id,
                "home": str(home), "workspace": str(workspace), "has_history": False}, research_id)
        return session

    @asynccontextmanager
    async def _admission(self, research_id, generation, runtime_context, *gates):
        acquired = []
        announced = False
        wait_started = asyncio.get_running_loop().time()
        try:
            for gate in gates:
                waiting = asyncio.create_task(gate.acquire())
                try:
                    while not waiting.done():
                        self._assert_arbitration_open(runtime_context)
                        if not await asyncio.to_thread(self.control.allows_progress, research_id, generation):
                            raise ResearchStopped("等待模型容量期间研究已停止")
                        if (runtime_context.get("arbitration_id") and not announced and not waiting.done()
                                and asyncio.get_running_loop().time() - wait_started >= 0.25):
                            self.store.emit(research_id, "arbitration.capacity_wait", {
                                "arbitration_id": runtime_context["arbitration_id"], "execution_phase": "waiting_capacity"})
                            announced = True
                        await asyncio.wait({waiting}, timeout=0.2)
                    await waiting
                    acquired.append(gate)
                finally:
                    if not waiting.done():
                        waiting.cancel()
                        await asyncio.gather(waiting, return_exceptions=True)
                    elif gate not in acquired and not waiting.cancelled() and waiting.exception() is None:
                        gate.release()
            project = await asyncio.to_thread(self.store.project, research_id)
            self._assert_arbitration_open(runtime_context)
            watchdog_event = self.store.get("watchdog_event", runtime_context.get("watchdog_event_id", "")) or {}
            watchdog_recovery = (watchdog_event.get("research_id") == research_id
                and watchdog_event.get("status") == "diagnosing"
                and watchdog_event.get("lease_token") == runtime_context.get("watchdog_lease_token"))
            if project["status"] in {"pausing", "paused", "blocked"} and not (project["status"] == "blocked" and watchdog_recovery):
                raise RuntimeBlocked("research_paused", "研究暂停期间不启动新的模型回合")
            if runtime_context.get("arbitration_id") and announced:
                self.store.emit(research_id, "arbitration.capacity_acquired", {
                    "arbitration_id": runtime_context["arbitration_id"], "execution_phase": "judging"})
            yield
        finally:
            for gate in reversed(acquired):
                gate.release()

    def _assert_arbitration_open(self, runtime_context):
        wid = (runtime_context or {}).get("watchdog_event_id")
        if wid:
            event = self.store.get("watchdog_event", wid) or {}
            if not event:
                raise ResearchStopped("Watch Dog 诊断记录已经失效")
            project = self.store.project(event.get("research_id", ""))
            line = self.store.get("line", project["id"] + ":" + event.get("line_id", "")) or {}
            if (event.get("status") != "diagnosing"
                    or event.get("lease_token") != runtime_context.get("watchdog_lease_token")
                    or project["status"] not in {"running", "blocked"} or project.get("stop_reason")
                    or line.get("finish_requested") or line.get("direction_epoch") != event.get("direction_epoch")
                    or line.get("cycle_id") != event.get("cycle_id")):
                raise ResearchStopped("Watch Dog 诊断范围已经停止或失效")
        aid = (runtime_context or {}).get("arbitration_id")
        if aid:
            request = self.store.get("arbitration_request", aid)
            if not request or request["status"] in {"cancelled", "stale", "exhausted", "needs_external_input"}:
                raise ResearchStopped("该 God 仲裁范围已经取消或失效")

    async def execute_turn(self, *, research_id, agent_id, role, task_id, turn_id,
                           prompt, schema, direction_epoch=1, model=None, context=None, runtime_context=None,
                           repaired_validator=None):
        runtime_context = runtime_context or {}
        private_score = bool(runtime_context.get("private_score", runtime_context.get("suppress_chat")
            and runtime_context.get("discussion_protocol") != 2))
        available = self.availability()
        if not available["available"]:
            raise RuntimeBlocked(available["code"], available["message"])
        project = self.store.project(research_id)
        generation = project["control_generation"]
        session = self.ensure_session(research_id, agent_id, direction_epoch)
        logical_key = digest([research_id, agent_id, task_id, turn_id])
        concurrency = project["config_snapshot"]["team"].get("model_concurrency", 4)
        project_semaphore = self.project_semaphores.setdefault(research_id, asyncio.Semaphore(concurrency))
        provider = self.store.get("provider", project["provider_config_id"]) or {}
        benchmark = provider.get("concurrency_benchmark") or {}
        measured_gates = []
        if (benchmark.get("recommended_limit") and benchmark.get("base_url") == provider.get("base_url")
                and benchmark.get("model") == provider.get("model")
                and benchmark.get("credential_version") == provider.get("credential_version")):
            key = digest([project["provider_config_id"], benchmark])
            measured_gates.append(self.provider_semaphores.setdefault(key, asyncio.Semaphore(int(benchmark["recommended_limit"]))))
        async with self._admission(research_id, generation, runtime_context or {},
                self.locks.setdefault(session["id"], asyncio.Lock()), project_semaphore,
                *measured_gates, *([self.semaphore] if self.semaphore is not None else [])):
            if not await asyncio.to_thread(self.control.allows_progress, research_id, generation):
                raise ResearchStopped("研究已停止或控制服务不可用")
            previous = self.store.get("execution", logical_key)
            if previous and previous["status"] == "completed":
                return previous["output"]
            # Corrections and new tasks use different logical keys but still
            # write the same SDK history. The organizer even shares its session
            # across projects, so fence by durable session, not just this turn.
            session_executions = self.store.list("execution", session_id=session["session_id"])
            if previous and all(item["id"] != previous["id"] for item in session_executions):
                session_executions.append(previous)
            for execution in session_executions:
                execution_id = execution.get("execution_attempt_id", execution["id"])
                if execution.get("status") not in {"registered", "running", "unknown"}:
                    if execution.get("exit_confirmed") or execution.get("exit_reconciled"):
                        self.processes.pop(execution_id, None)
                        self._release_runtime_job(execution_id)
                    continue
                if not execution_process_exited(execution):
                    raise RuntimeBlocked("execution_unknown", "同一 DSH 会话的旧执行尚未确认退出，等待回执后继续")
                await asyncio.to_thread(self.control.complete_execution, execution_id)
                self.store.patch("execution", execution["id"], status="interrupted", exit_reconciled=True, exit_confirmed=True)
                self.processes.pop(execution_id, None)
                self._release_runtime_job(execution_id)
            # The preceding owner may have saved history while this turn waited
            # for the session lock. Choose start/resume from the admitted state.
            session = self.ensure_session(research_id, agent_id, direction_epoch)
            interrupted_history = any(e.get("session_id") == session["session_id"] and e.get("status") in {"interrupted", "unknown"}
                                      for e in self.store.list("execution", session_id=session["session_id"]))
            secret = self.credentials.get_secret(project["provider_config_id"], version=project.get("credential_version"))
            if not secret:
                raise RuntimeBlocked("credential_missing", "请先在设置中保存 DeepSeek API Key")
            attempt = (previous or {}).get("attempt", 0) + 1
            execution_id = f"{logical_key}-{attempt}"
            token_limit = output_tokens(private_score, runtime_context.get("max_output_tokens"))
            record = {"status": "registered", "attempt": attempt, "execution_attempt_id": execution_id,
                "max_output_tokens": token_limit,
                "conversation_id": (runtime_context or {}).get("conversation_id"),
                "agent_id": agent_id, "task_id": task_id, "turn_id": turn_id, "session_id": session["session_id"],
                "control_generation": generation, "created_at": datetime.now(timezone.utc).isoformat(), **available}
            self.store.put("execution", logical_key, record, research_id)
            await asyncio.to_thread(self.control.register_process, research_id, execution_id, None, None, "agent",
                                    control_generation=generation)
            env = {k: v for k, v in os.environ.items() if not any(s in k.upper() for s in ("API_KEY", "TOKEN", "SECRET", "PASSWORD"))}
            env["PYTHONIOENCODING"] = "utf-8"
            kwargs = {"creationflags": 0x08000000} if os.name == "nt" else {"start_new_session": True}
            try:
                if os.name == "nt":
                    from backend.adapters.runtime_job import RuntimeJob
                    self.runtime_jobs[execution_id] = RuntimeJob()
                proc = await asyncio.create_subprocess_exec(sys.executable, "-m", "backend.adapters.sdk_child",
                    stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                    cwd=str(Path(__file__).resolve().parents[2]), env=env, **kwargs)
            except BaseException as error:
                self._release_runtime_job(execution_id)
                await asyncio.to_thread(self.control.complete_execution, execution_id)
                details = exception_diagnostics(error, "spawn_owner", (secret, prompt))
                details.update(execution_attempt_id=execution_id, session_id=session["session_id"])
                failure = {"code": "runtime_owner_start_failed",
                    "message": diagnostic_message("SDK 子进程启动失败。", details), "diagnostics": details}
                self.store.patch("execution", logical_key, status="failed", error_code=failure["code"],
                    error_message=failure["message"], error=failure, exit_confirmed=True,
                    completed_at=datetime.now(timezone.utc).isoformat())
                self.store.emit(research_id, "agent.failed", {**failure, "mode": "live",
                    "execution_attempt_id": execution_id, "exit_confirmed": True},
                    agent_id=agent_id, execution_id=execution_id, task_id=task_id)
                raise
            self.processes[execution_id] = proc
            exit_confirmed = False
            capability = None
            turn_completed = False
            runtime_phase = "register_owner"
            runtime_start_sent = False
            never_started = False
            child_error_received = False
            exit_receipt = {}
            stderr_tail = bytearray()
            stderr_task = asyncio.create_task(_read_stderr_tail(proc.stderr, stderr_tail))
            try:
                try:
                    proc_create_time = psutil.Process(proc.pid).create_time()
                except psutil.NoSuchProcess as error:
                    never_started = not runtime_start_sent
                    try:
                        await asyncio.wait_for(asyncio.shield(stderr_task), 0.5)
                    except asyncio.TimeoutError:
                        pass
                    raise RuntimeBlocked("dsh_interrupted", "SDK 子进程在启动握手前已退出") from error
                await asyncio.to_thread(self.control.register_process, research_id, execution_id, proc.pid,
                    proc_create_time, "agent", control_generation=generation)
                self.store.patch("execution", logical_key, status="running", pid=proc.pid, started_at=datetime.now(timezone.utc).isoformat(),
                                 pid_create_time=proc_create_time)
                self.store.emit(research_id, "agent.started", {"mode": "live", "role": role, "execution_attempt_id": execution_id,
                    "attempt": attempt, "session_id": session["session_id"]}, agent_id=agent_id, execution_id=execution_id, task_id=task_id)
                deadline = datetime.fromisoformat(project["deadline_at"].replace("Z", "+00:00"))
                payload = {"api_key": secret, "home": session["home"], "workspace": session["workspace"],
                    "session_id": session["session_id"], "resume": session.get("has_history", False) or interrupted_history,
                    "prompt": prompt, "parent_pid": os.getpid(), "parent_create_time": psutil.Process().create_time(), "deadline_at": project["deadline_at"],
                    "timeout": max(1, (deadline - datetime.now(timezone.utc)).total_seconds()), "max_output_tokens": token_limit,
                    "model": (model or {}).get("model", (model or {}).get("model_id", "deepseek-flash")),
                    "base_url": messages_base_url((model or {}).get("base_url"))}
                payload["dsh_bin"] = available.get("dsh_bin")
                payload.update(runtime_protocol=1, execution_attempt_id=execution_id)
                if execution_id in self.runtime_jobs:
                    payload["runtime_job_name"] = self.runtime_jobs[execution_id].name
                if self.runner is None:
                    raise RuntimeBlocked("tool_gateway_missing", "未绑定科研工具网关，拒绝启动真实 Harness")
                if self.gateway is None:
                    from backend.adapters.gateway import ToolGateway
                    self.gateway = ToolGateway(self.store, self.control, self.runner)
                def artifact_ids(value):
                    if isinstance(value, dict):
                        return ([value["artifact_id"]] if value.get("artifact_id") else []) + [a for v in value.values() for a in artifact_ids(v)]
                    if isinstance(value, list):
                        return [a for v in value for a in artifact_ids(v)]
                    return []
                capability = self.gateway.register(research_id=research_id, role=role, agent_id=agent_id,
                    execution_id=execution_id, control_generation=generation, task_id=task_id,
                    sdk_owner_pid=proc.pid, sdk_owner_create_time=proc_create_time,
                    redact_secret=secret,
                    permitted_artifact_ids=artifact_ids(context or {}), **(runtime_context or {}))
                payload.update(gateway_url=self.gateway.url, gateway_token=capability, role=role,
                    auxiliary=private_score,
                    has_inputs=bool(project.get("workspace_path")),
                    plugin_entry=str(Path(__file__).resolve().parents[2] / "packages" / "dsh-plugin-research" / "index.js"))
                if role == "watchdog":
                    payload.update(
                        data_dir=str(self.store.data_dir.resolve()),
                        repo_root=str(Path(__file__).resolve().parents[2]),
                        input_dir=str(Path(project["workspace_path"]).expanduser().resolve()) if project.get("workspace_path") else "",
                    )
                runtime_phase = "send_payload"
                proc.stdin.write((json.dumps(payload, ensure_ascii=False) + "\n").encode())
                await proc.stdin.drain()
                final = None
                offset = 0
                message_reader = RuntimeMessageReader(proc.stdout)
                while True:
                    try:
                        line = await asyncio.wait_for(message_reader.readline(), 0.4)
                    except asyncio.TimeoutError:
                        self._assert_arbitration_open(runtime_context)
                        if not await asyncio.to_thread(self.control.allows_progress, research_id, generation):
                            raise ResearchStopped("研究已终止")
                        continue
                    if not line:
                        break
                    self._assert_arbitration_open(runtime_context)
                    offset += 1
                    try:
                        raw_item = json.loads(line.decode("utf-8", errors="replace"))
                    except json.JSONDecodeError:
                        continue
                    from backend.services.credentials import redact_value
                    item = redact_value(raw_item, secret, replacements=((capability, "[CAPABILITY]"),))
                    if item.get("type") == "runtime_ready":
                        if item.get("execution_attempt_id") != execution_id or runtime_start_sent:
                            raise RuntimeBlocked("runtime_protocol_error", "SDK 启动握手身份无效")
                        job = self.runtime_jobs.get(execution_id)
                        if job is not None:
                            if job.active_processes() < 1:
                                raise RuntimeBlocked("runtime_containment_failed", "SDK 未加入受监督进程容器")
                            self.attached_jobs.add(execution_id)
                            # Persist before authorizing native startup. A later
                            # Worker can independently query this exact Job even
                            # if its original owner PID is no longer discoverable.
                            self.store.patch("execution", logical_key, runtime_containment={
                                "kind": "windows_job", "name": job.name})
                        if not await asyncio.to_thread(self.control.allows_progress, research_id, generation):
                            raise ResearchStopped("研究已停止，不启动原生运行时")
                        # Set before sending: a partial/broken write can still
                        # have delivered authorization, so it cannot prove no start.
                        runtime_start_sent = True
                        proc.stdin.write((json.dumps({"type": "runtime_start", "execution_attempt_id": execution_id}) + "\n").encode())
                        await proc.stdin.drain()
                        proc.stdin.close()
                        continue
                    if item.get("type") == "runtime_phase":
                        if isinstance(item.get("phase"), str) and item["phase"] in PHASES:
                            runtime_phase = item["phase"]
                        continue
                    if item.get("type") == "error" and item.get("diagnostics"):
                        item["diagnostics"] = sanitize_diagnostics(item["diagnostics"], (secret, capability, prompt))
                        item["message"] = safe_text(item.get("message"), (secret, capability, prompt))
                    # Keep the SDK payload; committed tools also drive the live conversation.
                    from backend.persistence.event_views import tool_event_type
                    self.store.emit(research_id, tool_event_type(item), {"execution_attempt_id": execution_id,
                        "source_cursor": offset, "notification": item}, agent_id=agent_id,
                        conversation_id=(runtime_context or {}).get("conversation_id"), task_id=task_id)
                    if item.get("type") == "notification" and item.get("method") == "session.event":
                        event_payload = item.get("payload", {})
                        if event_payload.get("sessionId") == session["session_id"] and event_payload.get("event", {}).get("type") == "agent/inbox/spliced":
                            self.store.patch("dsh_session", session["id"], has_history=True)
                    if item.get("type") == "result":
                        final = item
                    if item.get("type") == "error":
                        child_error_received = True
                        never_started = (not runtime_start_sent and item.get("runtime_never_started") is True
                            and item.get("execution_attempt_id") == execution_id)
                        if not await asyncio.to_thread(self.control.allows_progress, research_id, generation):
                            raise ResearchStopped("研究终止后到达的运行时错误只归档")
                        raise RuntimeBlocked(item.get("code", "dsh_error"), item.get("message", "Harness 执行失败"),
                            http_status=item.get("http_status"), provider_error_code=item.get("provider_error_code"),
                            diagnostics=item.get("diagnostics"))
                await proc.wait()
                if execution_id in self.attached_jobs:
                    exit_confirmed = await self._confirm_owner_exit(execution_id, proc, exit_receipt)
                    if not exit_confirmed:
                        raise RuntimeBlocked("execution_unknown", "SDK 后代进程退出尚未确认")
                else:
                    exit_confirmed = True
                await asyncio.shield(stderr_task)
                if not final or proc.returncode:
                    if not await asyncio.to_thread(self.control.allows_progress, research_id, generation):
                        raise ResearchStopped("研究已终止，Harness 进程已退出")
                    raise RuntimeBlocked("dsh_interrupted", "Harness 未产生完整的合法结果；已保留原始事件")
                if not await asyncio.to_thread(self.control.allows_progress, research_id, generation):
                    raise ResearchStopped("迟到结果只归档，不推进研究")
                self.store.patch("dsh_session", session["id"], has_history=True)
                if final.get("finish_reason") == "max-tokens":
                    failure = truncated_output_error()
                    raise RuntimeBlocked(failure["code"], failure["message"])
                result = parse_final_object(final["final_response"], schema,
                    finish_reason=final.get("finish_reason"),
                    validate_repaired=repaired_validator,
                    record_repair=lambda audit: self.store.emit(research_id, "agent.json_repair", {
                        **audit, "execution_attempt_id": execution_id},
                        agent_id=agent_id, execution_id=execution_id, task_id=task_id))
                message_id = self.gateway.last_message(capability) if capability else None
                self.store.complete_model_turn(logical_key, result, session_id=session["id"],
                    fields={"finish_reason": final.get("finish_reason"), "message_id": message_id,
                        "actual_model": final.get("actual_model", "unknown"), "exit_confirmed": True, **exit_receipt},
                    payload={"mode": "live", "execution_attempt_id": execution_id, "finish_reason": final.get("finish_reason")})
                turn_completed = True
                return result
            except BaseException as error:
                if proc.stdin and not proc.stdin.is_closing():
                    proc.stdin.close()
                if not child_error_received and not runtime_start_sent and execution_id not in self.attached_jobs:
                    never_started = True
                cleanup_receipt = dict(exit_receipt)
                if not exit_confirmed:
                    try:
                        exit_confirmed = await self._confirm_owner_exit(execution_id, proc, cleanup_receipt,
                            never_started=never_started)
                    except (psutil.Error, OSError):
                        exit_confirmed = False
                cancelled = isinstance(error, (ResearchStopped, asyncio.CancelledError))
                monitor_finished = (isinstance(error, asyncio.CancelledError)
                    and error.args == ("monitor_run_finished",)
                    and role == "implementation" and turn_id.startswith("monitor-"))
                # Cleanup has yielded to the reader. Use the available tail here
                # without another cancellation point before failure persistence.
                private = (secret, capability, prompt)
                details = sanitize_diagnostics(getattr(error, "diagnostics", None), private)
                if not details and not cancelled:
                    details = exception_diagnostics(error, runtime_phase, private)
                details.setdefault("phase", runtime_phase)
                details.update(execution_attempt_id=execution_id, session_id=session["session_id"])
                if proc.returncode is not None:
                    details["owner_exit_code"] = proc.returncode
                if stderr_tail:
                    owner_stderr = safe_text(bytes(stderr_tail), private, tail=True)
                    details["stderr_tail"] = safe_text(details.get("stderr_tail", "") + "\n" + owner_stderr, private, tail=True)
                if isinstance(error, RuntimeBlocked):
                    error.diagnostics = details
                    if error.code in {"dsh_runtime_error", "dsh_interrupted"} and "阶段：" not in str(error):
                        error.args = (diagnostic_message(str(error), details),)
                safe_error = {"code": getattr(error, "code", type(error).__name__),
                    "message": safe_text(str(error), private) if isinstance(error, RuntimeBlocked) else "本次执行已取消，已保留已有内容。" if cancelled else diagnostic_message("DSH 运行时异常。", details),
                    "http_status": getattr(error, "http_status", None), "provider_error_code": getattr(error, "provider_error_code", None),
                    "diagnostics": details}
                if monitor_finished:
                    safe_error.update(code="monitor_run_finished", cancellation_reason="experiment_finished",
                        message="实验已结束，进度监控已停止。" if exit_confirmed else "实验已结束，正在确认进度监控退出。")
                try:
                    self.store.patch("execution", logical_key, status="unknown" if not exit_confirmed else "interrupted" if isinstance(error, (ResearchStopped, asyncio.CancelledError)) else "failed",
                                     error_code=safe_error["code"], error_message=safe_error["message"], error=safe_error,
                                     http_status=safe_error["http_status"], provider_error_code=safe_error["provider_error_code"],
                                     cancellation_reason=safe_error.get("cancellation_reason"),
                                     exit_confirmed=exit_confirmed, completed_at=datetime.now(timezone.utc).isoformat(), **cleanup_receipt)
                    self.store.emit(research_id, "agent.cancelled" if isinstance(error, (ResearchStopped, asyncio.CancelledError)) else "agent.failed",
                        {"mode": "live", "execution_attempt_id": execution_id, **safe_error,
                         "exit_confirmed": exit_confirmed}, agent_id=agent_id, execution_id=execution_id, task_id=task_id)
                except Exception as persistence_error:
                    if not is_storage_busy(persistence_error):
                        raise
                    # The independent exit receipt below remains writable while
                    # business SQLite is busy; recovery reconciles the old row.
                    print(json.dumps({"event": "agent.failure_persistence_deferred", "code": "storage_busy",
                        "execution_id": execution_id, "exit_confirmed": exit_confirmed}), flush=True)
                if not exit_confirmed and not cancelled and isinstance(error, Exception):
                    raise RuntimeBlocked("execution_unknown", "DSH 执行退出尚未确认，保留原错误并等待退出回执后自动重试", diagnostics=details) from error
                raise
            finally:
                if proc.stdin and not proc.stdin.is_closing():
                    proc.stdin.close()
                if not stderr_task.done():
                    stderr_task.cancel()
                if exit_confirmed:
                    self.processes.pop(execution_id, None)
                    self._release_runtime_job(execution_id)
                if capability and self.gateway:
                    try:
                        self.gateway.revoke(capability, interrupted=not turn_completed)
                    except Exception as cleanup_error:
                        if not is_storage_busy(cleanup_error):
                            raise
                if self.runner and hasattr(self.runner, "cancel_light_execution"):
                    try:
                        await asyncio.to_thread(self.runner.cancel_light_execution, execution_id)
                    except Exception:
                        pass
                try:
                    if exit_confirmed:
                        await asyncio.to_thread(self.control.complete_execution, execution_id)
                except Exception:
                    pass
                await asyncio.gather(stderr_task, return_exceptions=True)

    def get_execution(self, execution_id):
        return next((e for e in self.store.list("execution") if e.get("execution_attempt_id") == execution_id), None)

    def message_reference(self, research_id, agent_id, task_id, turn_id):
        record = self.store.get("execution", digest([research_id, agent_id, task_id, turn_id]))
        return record.get("message_id") if record else None

    async def cancel_execution(self, execution_id):
        proc = self.processes.get(execution_id)
        execution = self.get_execution(execution_id)
        if execution is None:
            return {"execution_id": execution_id, "exit_confirmed": False}
        if execution.get("status") in {"completed", "failed", "interrupted"} and execution.get("exit_confirmed") is not False:
            self.processes.pop(execution_id, None)
            self._release_runtime_job(execution_id)
            return {"execution_id": execution_id, "exit_confirmed": True}
        receipt = {}
        confirmed = execution_process_exited(execution)
        try:
            if not confirmed and proc and execution_id in self.attached_jobs:
                confirmed = await self._confirm_owner_exit(execution_id, proc, receipt)
            elif not confirmed and execution.get("process_tree_complete"):
                from backend.runtime.processes import terminate_identity
                identities = list(execution.get("process_tree") or [])
                if execution.get("pid"):
                    identities.append(execution)
                results = [await asyncio.to_thread(terminate_identity, item["pid"], item.get("pid_create_time"))
                    for item in identities]
                confirmed = bool(results) and all(results)
            elif not confirmed and proc and proc.returncode is None:
                confirmed = await asyncio.to_thread(kill_tree, proc.pid, receipt=receipt)
        except (psutil.Error, OSError):
            confirmed = False
        try:
            with self.store.connect(True) as connection:
                current = self.store._get(connection, "execution", execution["id"])
                if current and current.get("execution_attempt_id") == execution_id:
                    # The SDK can commit its output while cancellation waits on
                    # the OS. Preserve that completion and never overwrite a
                    # newer attempt that reused this logical execution key.
                    if current.get("status") in {"completed", "failed", "interrupted"} and current.get("exit_confirmed") is not False:
                        confirmed = True
                    else:
                        self.store._put(connection, "execution", current["id"], {**current,
                            "status": "interrupted" if confirmed else "unknown", "exit_confirmed": confirmed,
                            **receipt}, current["research_id"])
        finally:
            if confirmed:
                await asyncio.to_thread(self.control.complete_execution, execution_id)
                self.processes.pop(execution_id, None)
                self._release_runtime_job(execution_id)
        return {"execution_id": execution_id, "exit_confirmed": confirmed}

    def export_session(self, session_id):
        return {"session_id": session_id, "executions": [e for e in self.store.list("execution") if e.get("session_id") == session_id]}

    def reset_context(self, research_id, agent_id, direction_epoch):
        return self.ensure_session(research_id, agent_id, direction_epoch)

    async def close(self):
        for execution_id in list(self.processes):
            try:
                await self.cancel_execution(execution_id)
            except Exception:
                # A failed receipt write must not skip the remaining cleanup.
                pass
        if self.gateway:
            await asyncio.to_thread(self.gateway.close)
        for execution_id in list(self.runtime_jobs):
            self._release_runtime_job(execution_id)
