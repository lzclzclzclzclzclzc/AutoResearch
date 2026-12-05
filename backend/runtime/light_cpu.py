"""Registered numeric CPU analysis over immutable evidence.

Ordinary Python runs in a supervised child with resource and stop controls.
Workspace/data access rules are separate from code capabilities. This process
supervision is not a filesystem security boundary.
"""
from __future__ import annotations

import ast
import copy
import json
import mimetypes
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any

from .control import ControlUnavailable, iso_now
from .processes import ManagedProcess, identity_alive, terminate_identity

ROLES = {"exploration", "critic", "implementation", "verify"}
LIGHT_CPU_ROLES = ROLES
# Include the import footprint of NumPy/pandas in the supervised process tree.
LIGHT_CPU_MEMORY_BYTES = 512 * 1024 * 1024
TERMINAL = {"completed", "execution_failed", "cancelled", "interrupted"}


class LightCpuError(ValueError):
    """Validation or execution error raised by light CPU services."""


def validate_numeric_code(code: str) -> tuple[ast.Module, dict, dict]:
    """Validate Python syntax without rewriting code or restricting capabilities.

    The return shape is retained for existing callers; imports execute normally.
    Workspace rules are specified separately from Python language capabilities.
    """
    tree = ast.parse(code, "<light-cpu>", "exec")
    compile(tree, "<light-cpu>", "exec")
    return tree, {}, {}


def _log_diagnostic(event: str, **fields: Any) -> None:
    """Emit structured diagnostic JSON to stderr without raising."""
    try:
        payload = {"event": event, "timestamp": iso_now(), **fields}
        sys.stderr.write(json.dumps(payload, ensure_ascii=False, default=str) + "\n")
    except Exception:
        pass


def _public_job_view(job: dict) -> dict:
    """Return a caller-safe copy of a light CPU ledger record."""
    excluded = {"code", "launch_token", "_pending_db_sync", "_pending_record_cancellation"}
    return {key: value for key, value in copy.deepcopy(job).items() if key not in excluded}


class LightCpuService:
    """Synchronous execution facade and lifecycle coordinator over DshLightCpuProtocol."""

    def __init__(self, data_dir: Path, control: Any, resources: Any, instance_id: str,
                 generation: str, admission_check=None, owns_runner_lock: bool = False):
        self.data_dir = Path(data_dir).resolve()
        self.directory = self.data_dir / "light_cpu"
        self.directory.mkdir(parents=True, exist_ok=True)
        self.control, self.resources = control, resources
        self.instance_id, self.generation = instance_id, generation
        self.admission_check = admission_check or (lambda research_id: True)
        self.owns_runner_lock = owns_runner_lock
        self.jobs: dict[str, dict] = {}
        self.processes: dict[str, ManagedProcess] = {}
        self._active: set[str] = set()
        self._active_counts: dict[str, int] = {}
        self.stopped: set[str] = set()
        self._stop_dispatched: set[str] = set()
        self.cancelled_parents: set[str] = set()
        self.closed = threading.Event()
        self.lock = threading.RLock()
        self.creation_lock = threading.RLock()
        from .light_cpu_dsh import DshLightCpuProtocol
        self.dsh = DshLightCpuProtocol(self)
        self.reconcile_on_startup()
        self.maintenance = threading.Thread(target=self._reconcile_pending, name="light-cpu-reconcile", daemon=True)
        self.maintenance.start()

    @staticmethod
    def _parent_alive(context: dict) -> bool:
        pid, created = context.get("parent_pid"), context.get("parent_create_time")
        if pid is None and created is None:
            return True
        return bool(pid and created is not None and identity_alive(pid, created))

    def reconcile_on_startup(self) -> None:
        """Restore persisted light CPU records and reconcile any interrupted ownership."""
        self.dsh.reconcile_on_startup()

    def operation(self, payload: dict) -> dict:
        return self.dsh.operation(payload)

    def _gate_closed(self, job: dict) -> bool:
        rid = job["research_id"]
        parent = job.get("parent_execution_id")
        if (self.closed.is_set() or rid in self.stopped or parent in self.cancelled_parents
                or not self.admission_check(rid) or not self._parent_alive(job)
                or time.time() >= job["deadline_at"]):
            return True
        try:
            return not self.control.allows_progress(rid, job["control_generation"], job.get("control_epoch"))
        except ControlUnavailable:
            return True

    def _safe_dsh_op(self, op_base: dict, operation: str, **extra: Any) -> dict | None:
        try:
            return self.dsh.operation({**op_base, "operation": operation, **extra})
        except ControlUnavailable:
            return None

    def _release_active(self, execution_id: str) -> None:
        remaining = self._active_counts.get(execution_id, 0) - 1
        if remaining <= 0:
            self._active_counts.pop(execution_id, None)
            self._active.discard(execution_id)
        else:
            self._active_counts[execution_id] = remaining

    def _assert_creation_gate(self, job: dict, phase: str) -> None:
        rid = job["research_id"]
        generation = job["control_generation"]
        if not self._parent_alive(job):
            raise ControlUnavailable(f"父 Agent 执行已退出，禁止{phase}计算")
        if not self.control.allows_progress(rid, generation, job["control_epoch"]):
            raise ControlUnavailable(f"{phase}前控制门禁已关闭")

    def _assert_local_gate_locked(self, job: dict) -> None:
        rid = job["research_id"]
        parent = job.get("parent_execution_id")
        if (rid in self.stopped or parent in self.cancelled_parents or self.closed.is_set()
                or not self.admission_check(rid) or time.time() >= job["deadline_at"]):
            raise ControlUnavailable("本地启动门禁已关闭")

    def _wait_for_workers(self, execution_id: str) -> None:
        while True:
            with self.lock:
                worker = self.dsh.workers.get(execution_id)
            if worker is None or worker is threading.current_thread():
                return
            worker.join()

    def _await_prepared(self, op_base: dict, job: dict) -> None:
        execution_id = op_base["execution_id"]
        while True:
            with self.lock:
                if job["state"] not in {"starting", "preparing"}:
                    return
            if self._gate_closed(job):
                self._safe_dsh_op(op_base, "cancel")
                raise ControlUnavailable("研究停止、到期或控制服务不可用")
            worker = self.dsh.workers.get(execution_id)
            if worker is not None:
                worker.join(timeout=0.05)
                continue
            if self.closed.wait(0.02):
                raise ControlUnavailable("研究停止、到期或控制服务不可用")
            with self.lock:
                if job["state"] in {"starting", "preparing"}:
                    self.dsh._schedule(job)

    def _spawn_and_wait(self, op_base: dict, job: dict, claim: dict) -> tuple[ManagedProcess | None, int | None]:
        execution_id = op_base["execution_id"]
        spawn = claim["spawn"]
        process = ManagedProcess(
            spawn["argv"],
            spawn["cwd"],
            job["log_path"],
            spawn["env"],
            job["cpu_cores"],
            job["memory_bytes"],
            defer_creation=True,
        )
        self._assert_creation_gate(job, "创建")
        with self.creation_lock:
            self._assert_local_gate_locked(job)
            process.create_suspended()
            self.processes[execution_id] = process
        process.capture_identity()
        self._assert_creation_gate(job, "恢复执行")
        with self.creation_lock:
            self._assert_local_gate_locked(job)
            process.resume()
        while process.poll() is None:
            with self.lock:
                interval = 0.02 if job["state"] == "claimed" else 0.05
            if self.closed.wait(interval) or self._gate_closed(job):
                raise ControlUnavailable("研究停止或总时间到期")
            status = self.dsh.operation({**op_base, "operation": "status"})
            if status.get("stop_requested") or status["state"] in {"stopping", "finalizing"} | TERMINAL:
                raise ControlUnavailable("研究停止或控制门禁已关闭")
        if self._gate_closed(job):
            raise ControlUnavailable("结果返回前研究已停止")
        return process, process.poll()

    def execute(self, payload: dict) -> dict:
        """Drive a synchronous light CPU execution through the unified DSH protocol."""
        execution_id = str(payload.get("execution_id") or f"light-{uuid.uuid4().hex}")
        launch_token = uuid.uuid4().hex
        code = "" if "code" not in payload or payload.get("code") is None else payload["code"]
        ids = list(payload.get("evidence_ids", []))
        generation = int(payload.get("control_generation", 1))
        op_base = {
            **payload,
            "execution_id": execution_id,
            "launch_token": launch_token,
            "code": code,
            "evidence_ids": ids,
            "control_generation": generation,
        }
        try:
            response = self.dsh.operation({**op_base, "operation": "prepare"}, process_owner="runner")
        except PermissionError as exc:
            raise ValueError(str(exc)) from exc

        if response.get("result_ready"):
            return response["result"]

        with self.lock:
            job = self.jobs[execution_id]
            terminal_replay = job["state"] in TERMINAL
            self._active_counts[execution_id] = self._active_counts.get(execution_id, 0) + 1
            self._active.add(execution_id)

        if terminal_replay:
            try:
                self._wait_for_workers(execution_id)
                with self.lock:
                    return _public_job_view(job)
            finally:
                with self.lock:
                    self._release_active(execution_id)

        process = None
        owns_launch = False
        exit_code = None
        cancelled = False
        error_msg = None
        try:
            self._await_prepared(op_base, job)
            with self.lock:
                state = job["state"]
                stop_requested = bool(job.get("stop_requested"))
            if state not in TERMINAL and state != "finalizing" and not stop_requested:
                claim = self.dsh.operation({**op_base, "operation": "claim"})
                owns_launch = bool(claim.get("owns_launch"))
                if owns_launch and claim.get("spawn"):
                    process, exit_code = self._spawn_and_wait(op_base, job, claim)
                else:
                    while True:
                        status = self.dsh.operation({**op_base, "operation": "status"})
                        if status["result_ready"] or status["state"] in {"finalizing"} | TERMINAL:
                            break
                        if self.closed.wait(0.05) or self._gate_closed(job):
                            raise ControlUnavailable("研究停止、到期或控制门禁已关闭")
            elif stop_requested and state not in TERMINAL and state != "finalizing":
                self._safe_dsh_op(op_base, "cancel")
        except Exception as error:
            cancelled = isinstance(error, ControlUnavailable)
            error_msg = str(error)
        finally:
            try:
                exited = process.terminate() if process and process.pid else True
            except Exception:
                exited = False
            if process:
                process.close()
            self.processes.pop(execution_id, None)

            try:
                if cancelled and not self.closed.is_set():
                    with self.lock:
                        already_stopped = bool(job.get("stop_requested"))
                    if not already_stopped:
                        self._safe_dsh_op(op_base, "cancel")
                if owns_launch and not self.closed.is_set():
                    complete_extra: dict[str, Any] = {
                        "exit_code": exit_code,
                        "process_tree_exited": exited,
                        "cancelled": cancelled,
                    }
                    if error_msg:
                        complete_extra["error"] = error_msg
                    deadline = time.monotonic() + 0.5
                    while True:
                        try:
                            self._safe_dsh_op(op_base, "complete", **complete_extra)
                            break
                        except ValueError as exc:
                            if not exited or "exit has not been confirmed" not in str(exc) or time.monotonic() >= deadline:
                                raise
                            if self.closed.wait(0.02):
                                break

                if not self.closed.is_set():
                    self._wait_for_workers(execution_id)
                    with self.lock:
                        if job["state"] == "finalizing":
                            self.dsh._schedule(job)
                    self._wait_for_workers(execution_id)
            finally:
                with self.lock:
                    self._release_active(execution_id)

            with self.lock:
                result = _public_job_view(job)
                if self.closed.is_set() and result["state"] not in TERMINAL:
                    result["state"] = "cancelled" if cancelled or job.get("stop_requested") else "execution_failed"
                    result.setdefault("process_tree_exited", exited)
                    result.setdefault("ended_at", iso_now())
                    if error_msg:
                        result.setdefault("error", error_msg)
                elif result["state"] == "finalizing":
                    result["state"] = job.get("terminal_state", "cancelled" if cancelled else "execution_failed")
        return result

    def _artifacts(self, store, job, line_id=None):
        line_id = job.get("line_id") or line_id or job["agent_id"].split("/")[0]
        job["line_id"] = line_id
        if job.get("log_path") and Path(job["log_path"]).exists():
            with Path(job["log_path"]).open("rb") as stream:
                stream.seek(max(0, Path(job["log_path"]).stat().st_size - 65536))
                job["logs"] = stream.read().decode("utf-8", errors="replace")
            job["log_artifact"] = store.register_artifact(
                job["research_id"], job["log_path"], "text/plain", kind="light_cpu_log", line_id=line_id
            )
        if job.get("state") == "completed" and job.get("workspace_dir"):
            directory = Path(job["workspace_dir"])
            if not directory.exists():
                return
            internal = {
                "analysis.py", "run_numeric.py", "inputs.json", "stdout.log",
                "dsh-context.json", "bootstrap.claim", "bootstrap.receipt.json", "bootstrap.error.json",
                "launch-gate.json", "cancel.json",
            }
            outputs = []
            for path in sorted(directory.rglob("*")):
                if (not path.is_file() or not path.resolve().is_relative_to(directory.resolve())
                        or path.relative_to(directory).parts[0] in {"evidence", "__pycache__"}
                        or path.relative_to(directory).as_posix() in internal
                        or any(path.name.startswith(name + ".") for name in internal)):
                    continue
                outputs.append(store.register_artifact(
                    job["research_id"], path,
                    mimetypes.guess_type(path.name)[0] or "application/octet-stream",
                    kind="light_cpu_result", line_id=line_id, source_evidence_ids=job.get("evidence_ids", []),
                ))
            job["output_artifacts"] = outputs
            if outputs:
                job["artifact"] = next((a for a in outputs if a["name"] == "result.json"), outputs[0])

    def expire_due(self):
        with self.lock:
            active = [
                job for job in self.jobs.values()
                if job["execution_id"] not in self.dsh._reserving
                and job.get("state") in ("starting", "preparing", "prepared", "claimed", "running", "stopping", "reconciling")
            ]
            expired = {job["research_id"] for job in active if job["deadline_at"] <= time.time()}
        for rid in expired:
            if rid not in self._stop_dispatched:
                try:
                    self.stop_project(rid, "time_limit_reached")
                except Exception as exc:
                    _log_diagnostic("light_cpu_expire_stop_error", research_id=rid, error=exc)
        for job in active:
            parent = job.get("parent_execution_id")
            if parent and not self._parent_alive(job) and parent not in self.cancelled_parents:
                try:
                    self.cancel_parent(parent)
                except Exception as exc:
                    _log_diagnostic("light_cpu_expire_parent_error", parent_execution_id=parent, error=exc)

    def _reconcile_pending(self):
        while not self.closed.wait(0.5):
            try:
                self.dsh.maintain()
            except Exception as exc:
                _log_diagnostic("light_cpu_reconcile_loop_error", error=exc)

    def _terminate_matching(self, predicate) -> list[str]:
        with self.creation_lock:
            targets = [(eid, p) for eid, p in self.processes.items() if predicate(self.jobs.get(eid, {}))]
        for _, process in targets:
            threading.Thread(target=process.terminate, daemon=True).start()
        return [eid for eid, _ in targets]

    def cancel_parent(self, parent_execution_id: str) -> dict:
        self.cancelled_parents.add(parent_execution_id)
        predicate = lambda job: job.get("parent_execution_id") == parent_execution_id
        initial_pids = self._terminate_matching(predicate)
        dsh_ids: list[str] = []
        try:
            dsh_ids = self.dsh.cancel_matching(predicate, "parent_cancelled")
        except Exception as exc:
            _log_diagnostic("light_cpu_cancel_parent_dsh_error", parent_execution_id=parent_execution_id, error=exc)
        process_ids = self._terminate_matching(predicate)
        execution_ids = list(dict.fromkeys([*dsh_ids, *initial_pids, *process_ids]))
        return {"parent_execution_id": parent_execution_id, "state": "stopping", "execution_ids": execution_ids}

    def stop_project(self, research_id: str, reason: str = "user_requested"):
        self.stopped.add(research_id)
        predicate = lambda job: job.get("research_id") == research_id
        self._terminate_matching(predicate)
        dsh_ok = False
        try:
            self.dsh.cancel_matching(predicate, reason)
            dsh_ok = True
        except Exception as exc:
            _log_diagnostic("light_cpu_stop_project_dsh_error", research_id=research_id, reason=reason, error=exc)
        self._terminate_matching(predicate)
        if dsh_ok:
            self._stop_dispatched.add(research_id)

    def close(self):
        self.closed.set()
        # Drain the create/resume critical section before the Runner releases
        # its owner lock; an old execution cannot create after this snapshot.
        with self.creation_lock:
            processes = list(self.processes.values())
        for process in processes:
            process.terminate()
            process.close()
        self.maintenance.join(timeout=1)
        self.dsh.close()
