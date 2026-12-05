"""Independent experiment supervisor and re-exported resource/HTTP interfaces."""
from __future__ import annotations

import copy
import hashlib
import json
import os
import sqlite3
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any

from .control import ControlClient, ControlUnavailable, DurableJournal, _canonical, _request, iso_now, timestamp
from .processes import ManagedProcess, detect_resources, identity_alive, process_identity, sanitized_environment, terminate_identity
from .runner_http import RunnerClient, create_app, main
from .runner_resources import HELD, TERMINAL, ResourceConflict, ResourceService, host_memory_failure, read_metrics
from .scientific_json import loads as scientific_loads
from .scientific_json import numeric_status


def _log_diagnostic(event: str, **fields: Any) -> None:
    """Emit structured diagnostic JSON to stderr without raising."""
    try:
        payload = {"event": event, "timestamp": iso_now(), **fields}
        sys.stderr.write(json.dumps(payload, ensure_ascii=False, default=str) + "\n")
    except Exception:
        pass


class RunnerSupervisor:
    """Supervises experiment launches, containment, resource release, and deadlines."""

    def __init__(
        self,
        data_dir: str | Path = "data",
        control: Any = None,
        capacity: dict | None = None,
        self_url: str = "http://127.0.0.1:8767",
        process_factory=ManagedProcess,
    ):
        self.data_dir = Path(data_dir)
        self.runtime_dir = self.data_dir / "runner"
        self.runtime_dir.mkdir(parents=True, exist_ok=True)
        self._lock_file = (self.runtime_dir / "supervisor.lock").open("a+b")
        self._lock_file.seek(0)
        if os.name == "nt":
            import msvcrt

            try:
                msvcrt.locking(self._lock_file.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError as exc:
                self._lock_file.close()
                raise RuntimeError("An existing Runner owns the machine lock") from exc
        else:
            import fcntl

            fcntl.flock(self._lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        self.instance_id = uuid.uuid4().hex
        self.generation = uuid.uuid4().hex
        self.control = control or ControlClient()
        self.service = ResourceService(self.data_dir / "business.sqlite", self.control, capacity)
        self.journal = DurableJournal(self.runtime_dir / "journal")
        self._creation_lock = threading.RLock()
        self._state_lock = threading.RLock()
        self._control_check_lock = threading.Lock()
        self._operations: dict[str, dict] = {}
        self._starting_ids: set[str] = set()
        self._processes: dict[str, ManagedProcess] = {}
        self._cancelled: set[str] = set()
        self._stop_reasons: dict[str, str] = {}
        self._stop_operations: dict[str, dict] = {}
        self._stopped_projects: set[str] = set()
        self._stop_dispatched: set[str] = set()
        self._pending_stop_dispatch: dict[str, str] = {}
        self._control_recoveries: dict[str, dict] = {}
        self._unbound_reconciling: set[str] = set()
        self._shutdown = threading.Event()
        self._process_factory = process_factory
        self._self_url = self_url
        self._control_epoch = None
        self._control_ok = False
        records, self.journal_unknown = self.journal.read_all()
        self._historical = {r["experiment_run_id"]: r for r in records if r.get("kind") == "launch"}
        for record in records:
            if record.get("kind") == "cancel":
                self._cancelled.add(record["experiment_run_id"])
            elif record.get("kind") == "stop_operation":
                self._stop_operations[record["operation_id"]] = record
        self._reconcile_restart()
        from .light_cpu import LightCpuService

        self.light_cpu = LightCpuService(
            self.data_dir,
            self.control,
            self.service,
            self.instance_id,
            self.generation,
            admission_check=self._control_admits_project,
            owns_runner_lock=True,
        )
        # In-process callers can use light_cpu immediately after construction.
        # Initialize its shared gate before exposing that API, while allowing
        # recovery and stop endpoints to start when Control is unavailable.
        try:
            self._connect_control()
        except Exception:
            pass
        self._monitor_thread = threading.Thread(target=self._monitor, name="runner-monitor", daemon=True)
        self._monitor_thread.start()
        self._deadline_thread = threading.Thread(target=self._deadlines, name="runner-deadlines", daemon=True)
        self._deadline_thread.start()

    def _connect_control(self) -> None:
        # Serialize health observations, but never hold this lock in stop paths.
        with self._control_check_lock:
            try:
                self._refresh_control()
            except Exception:
                self._suspend_control_work()
                raise

    def _refresh_control(self) -> None:
        state = self.control.status()
        epoch = state["control_epoch"]
        if self._control_epoch and self._control_epoch != epoch:
            for run in self.service.runs():
                if run["state"] not in TERMINAL:
                    self.stop_project(run["research_id"], "control_restarted")
        self._control_epoch = epoch
        for rid, project in state.get("projects", {}).items():
            if project.get("stopped") and rid not in self._stop_dispatched:
                self.stop_project(rid, project.get("reason", "user_requested"))
        if hasattr(self.control, "register_supervisor"):
            self.control.register_supervisor(self.instance_id, f"{self._self_url}/stop-project")
        self._reconcile_control_recoveries(state)
        self._control_ok = True

    def _control_admits_project(self, research_id: str) -> bool:
        return (
            self._control_ok
            and not self._shutdown.is_set()
            and research_id not in self._stopped_projects
            and research_id not in self._control_recoveries
        )

    def _suspend_control_work(self) -> None:
        # A transport failure cancels admitted executions, not the project.
        # Keep every run tombstone and hold new admission until exit is proven.
        with self._creation_lock:
            self._control_ok = False
            with self._state_lock:
                active = [
                    dict(run)
                    for run in self._operations.values()
                    if run.get("state") not in TERMINAL or run.get("start_inflight") or run.get("reconciliation_pending")
                ]
            light_jobs = []
            if hasattr(self, "light_cpu"):
                with self.light_cpu.lock:
                    light_jobs = [
                        dict(job)
                        for job in self.light_cpu.jobs.values()
                        if job.get("state") not in TERMINAL
                        or not job.get("process_tree_exited")
                        or job.get("reconciliation_pending")
                    ]
            for work, key in [(run, "experiment_run_id") for run in active] + [(job, "execution_id") for job in light_jobs]:
                rid = work["research_id"]
                if rid in self._stopped_projects:
                    continue
                recovery = self._control_recoveries.setdefault(
                    rid,
                    {
                        "control_epoch": work.get("control_epoch", self._control_epoch),
                        "control_generation": work["control_generation"],
                        "runs": set(),
                        "light_jobs": set(),
                    },
                )
                recovery["runs" if key == "experiment_run_id" else "light_jobs"].add(work[key])
        for run in active:
            if run["experiment_run_id"] not in self._cancelled:
                self.request_stop(run["experiment_run_id"], "control_lost")
        # Lightweight jobs observe the same admission fence inside their own
        # supervision loop; their permanent stopped-project set is untouched.

    def _reconcile_control_recoveries(self, state: dict) -> None:
        for rid, recovery in list(self._control_recoveries.items()):
            project = state.get("projects", {}).get(rid, {})
            if (
                state["control_epoch"] != recovery["control_epoch"]
                or project.get("control_generation", recovery["control_generation"]) != recovery["control_generation"]
            ):
                self.stop_project(rid, "control_restarted")
                continue
            if not project.get("allowed") or project.get("stopped"):
                continue
            with self._creation_lock:
                with self._state_lock:
                    runs = [self._operations.get(identity, {}) for identity in recovery["runs"]]
                    ready = all(
                        run.get("state") in TERMINAL
                        and not run.get("start_inflight")
                        and not run.get("reconciliation_pending")
                        and run.get("terminal_proof", {}).get("process_tree_exited")
                        and run.get("terminal_proof", {}).get("start_operation_terminal")
                        for run in runs
                    )
                with self.light_cpu.lock:
                    jobs = [self.light_cpu.jobs.get(identity) for identity in recovery["light_jobs"]]
                    # Only jobs whose reservation never succeeded are removed.
                    ready = ready and all(
                        job is None
                        or (job.get("state") in TERMINAL and job.get("process_tree_exited") and not job.get("reconciliation_pending"))
                        for job in jobs
                    )
                if ready and self._control_recoveries.get(rid) is recovery and rid not in self._stopped_projects:
                    self._control_recoveries.pop(rid)

    def _reconcile_restart(self) -> None:
        # Exclusive OS lock proves all old Runner threads/late creates have ended.
        for run in self.service.runs():
            if run["state"] in TERMINAL:
                # A crash can happen after resource release commits and before
                # Control receives completion. Replaying the original start must
                # also return its historical result instead of creating a run.
                self._operations[run["experiment_run_id"]] = run
                if run.get("terminal_proof", {}).get("process_tree_exited"):
                    try:
                        self.control.complete_execution(run["experiment_run_id"])
                    except Exception:
                        run.update(reconciliation_pending=True, process_tree_exited=True, terminal_state=run["state"])
                continue
            self._cancelled.add(run["experiment_run_id"])
            record = self._historical.get(run["experiment_run_id"], run)
            pid = record.get("pid")
            created = record.get("process_create_time")
            exited = not pid or not identity_alive(pid, created)
            if pid and identity_alive(pid, created):
                exited = terminate_identity(pid, created)
            # A corrupt journal cannot prove an unrecorded operation/tree absent.
            if exited and not self.journal_unknown:
                for key in ("pid", "process_create_time", "process_backend", "log_path"):
                    if record.get(key) is not None:
                        run[key] = record[key]
                run.update(
                    state="interrupted",
                    stop_reason="runner_restarted",
                    recovery_proof_reason="old_runner_exited_and_job_closed",
                )
                # The ordinary completion path durably tombstones the old launch,
                # releases its exact binding, clears Control, and retries failures.
                self._finish(run, True)

    def resources(self) -> dict:
        return {
            **self.service.resources(),
            "light_cpu": self.service.light_jobs(),
            "runner_instance_id": self.instance_id,
            "runner_generation": self.generation,
            "control_epoch": self._control_epoch,
            "control_connected": self._control_ok,
            "journal_unknown": self.journal_unknown,
        }

    def run_light_cpu(self, payload: dict) -> dict:
        self._connect_control()
        if not self._control_admits_project(payload["research_id"]):
            raise ControlUnavailable("Runner is waiting for previous executions to finish reconciliation")
        return self.light_cpu.execute(payload)

    def light_cpu_operation(self, payload: dict) -> dict:
        # The protocol performs admission only for new prepares and claims.
        # Observation and cleanup remain available after the progress gate shuts.
        return self.light_cpu.operation(payload)

    def cancel_light_execution(self, parent_execution_id: str) -> dict:
        return self.light_cpu.cancel_parent(parent_execution_id)

    def request_allocation(self, payload: dict) -> dict:
        if self.journal_unknown or self._shutdown.is_set():
            raise ResourceConflict("Runner recovery is incomplete; resources remain isolated")
        self._connect_control()
        if payload["research_id"] in self._control_recoveries:
            raise ControlUnavailable("Runner is waiting for previous executions to finish reconciliation")
        allocation = self.service.request_allocation(payload)
        rid = payload["research_id"]
        if rid in self._stopped_projects or not self.control.allows_progress(rid, payload.get("control_generation", 1), self._control_epoch):
            self._stopped_projects.add(rid)
            self.service.cancel_unbound(rid, "project_stopped_during_allocation")
            raise ControlUnavailable("Project stopped before allocation could be delivered")
        return allocation

    def _prepare_launch_environment(self, payload: dict, run: dict) -> tuple[dict, Path, dict]:
        # Query physical availability outside creation critical section; ledger already holds reservation.
        physical = detect_resources(self.data_dir)
        if run["memory_bytes"] > physical["memory_available_bytes"]:
            raise ResourceConflict("Physical memory is occupied by external programs")
        physical_gpus = {g["uuid"]: g for g in physical.get("gpus", [])}
        for gpu in run.get("gpu_uuids", []):
            if gpu not in physical_gpus or physical_gpus[gpu]["memory_free_bytes"] < run.get("gpu_memory_bytes", 0):
                raise ResourceConflict("Allocated GPU is unavailable or occupied externally")
            if not physical_gpus[gpu].get("occupancy_known") or physical_gpus[gpu].get("process_ids"):
                raise ResourceConflict("GPU occupancy is unknown or an external process holds the device")
        environment = sanitized_environment(
            {
                **(payload.get("env") or {}),
                "AUTORESEARCH_INPUT_DIR": run.get("input_dir") or "",
                "AUTORESEARCH_WORKSPACE_DIR": str(Path(run["cwd"]).resolve()),
            },
            run.get("gpu_uuids"),
        )
        log_path = Path(run["log_path"])
        log_path.parent.mkdir(parents=True, exist_ok=True)
        return physical, log_path, environment

    def start(self, payload: dict) -> dict:
        run_id = payload.get("experiment_run_id") or payload.get("run_id")
        if not run_id or not payload.get("command") or not payload.get("cwd"):
            raise ResourceConflict("Run identity, argument-list command and workspace are required")
        if not isinstance(payload["command"], list):
            raise ResourceConflict("Experiment commands must be an argument list; shell is disabled")
        rid = payload["research_id"]
        with self._state_lock:
            operation = self._operations.get(run_id)
            if operation:
                if operation["start_operation_id"] != payload["start_operation_id"]:
                    raise ResourceConflict("Run identity cannot be reused by another start operation")
                return self.status(run_id)
            if rid in self._control_recoveries:
                raise ControlUnavailable("Runner is waiting for previous executions to finish reconciliation")
            if run_id in self._cancelled or rid in self._stopped_projects or self.journal_unknown:
                raise ResourceConflict("A terminal cancellation tombstone forbids this start")
            if run_id in self._starting_ids:
                return {"experiment_run_id": run_id, "start_operation_id": payload["start_operation_id"], "state": "starting"}
            self._starting_ids.add(run_id)
        try:
            self._connect_control()
            if not self.control.allows_progress(rid, payload.get("control_generation", 1), self._control_epoch):
                raise ControlUnavailable("Independent control gate denied experiment")
            run = self.service.begin_start(payload, self.instance_id, self.generation)
        except BaseException:
            with self._state_lock:
                self._starting_ids.discard(run_id)
            raise
        # The DB admission is permanent. I/O waits occur outside the creation lock.
        with self._state_lock:
            prior = self._operations.setdefault(run_id, {**run, "start_inflight": True})
            if prior["start_operation_id"] != run["start_operation_id"]:
                raise ResourceConflict("Start operation identity conflict")
            if not prior.get("start_inflight"):
                return self.status(run_id)
        prepared_process = None
        try:
            run.update(
                kind="launch",
                record_id=f"launch-{run_id}",
                control_epoch=self._control_epoch,
                log_path=str((self.runtime_dir / "logs" / f"{hashlib.sha256(run_id.encode()).hexdigest()}.log").resolve()),
            )
            self.journal.append(run).result(timeout=5)
            self.control.register_process(
                rid,
                run_id,
                kind="experiment",
                control_epoch=self._control_epoch,
                control_generation=run["control_generation"],
                supervisor_id=self.instance_id,
            )
            physical, log_path, environment = self._prepare_launch_environment(payload, run)
            if not self.control.allows_progress(rid, run["control_generation"], self._control_epoch):
                raise ControlUnavailable("Project stopped before process creation")
            prepared_process = self._process_factory(
                payload["command"],
                payload["cwd"],
                log_path,
                environment,
                run["cpu_cores"],
                run["memory_bytes"],
                defer_creation=True,
            )
            with self._creation_lock:
                self._assert_local_gate(run)
                process = prepared_process
                process.create_suspended()
                self._processes[run_id] = process
                run.update(pid=process.pid, process_backend=physical["process_backend"])
            process.capture_identity()
            run["process_create_time"] = process.create_time
            self.journal.append(run).result(timeout=5)
            self.control.register_process(
                rid,
                run_id,
                pid=process.pid,
                create_time=process.create_time,
                kind="experiment",
                control_epoch=self._control_epoch,
                control_generation=run["control_generation"],
                supervisor_id=self.instance_id,
            )
            if not self.control.allows_progress(rid, run["control_generation"], self._control_epoch):
                raise ControlUnavailable("Project stopped before process resume")
            with self._creation_lock:
                self._assert_local_gate(run)
                process.resume()
                run.update(state="running", started_at=iso_now())
            with self._state_lock:
                self._operations[run_id].update(run)
            self.service.update_running(run)
            return self.status(run_id)
        except Exception as exc:
            with self._creation_lock:
                self._cancelled.add(run_id)
                process = self._processes.get(run_id) or prepared_process
            exited = process.terminate() if process and getattr(process, "pid", True) else True
            try:
                allowed = self.control.allows_progress(rid)
            except Exception:
                allowed = False
            run.update(
                state="cancelled" if rid in self._stopped_projects or not allowed else "execution_failed",
                error=str(exc),
                stop_reason="start_interrupted",
            )
            self._finish(run, exited)
            if prepared_process is not None and run_id not in self._processes:
                prepared_process.close()
            if not exited:
                raise ResourceConflict("Process exit could not be confirmed; resource reservation is retained") from exc
            final = self.status(run_id)
            if final.get("state") == "execution_failed" and final.get("terminal_proof", {}).get("start_operation_terminal"):
                # Admission succeeded and cleanup has a durable terminal proof.
                # This is a scientific execution result, so callers can package it for Verify.
                return final
            raise
        finally:
            with self._state_lock:
                self._operations[run_id]["start_inflight"] = False
                self._starting_ids.discard(run_id)

    submit = start

    def _assert_local_gate(self, run: dict) -> None:
        # No DB, disk or network calls in this critical section.
        if (
            not self._control_ok
            or run["control_epoch"] != self._control_epoch
            or self._shutdown.is_set()
            or run["experiment_run_id"] in self._cancelled
            or run["research_id"] in self._stopped_projects
            or run["research_id"] in self._control_recoveries
            or run["deadline_at"] <= time.time()
        ):
            raise ControlUnavailable("Local execution gate is closed")

    def _proof(self, run: dict, reason: str = "process_tree_exited") -> dict:
        return {
            key: run[key]
            for key in ("allocation_id", "grant_revision", "experiment_run_id", "runner_generation", "start_operation_id")
        } | {
            "process_tree_exited": True,
            "start_operation_terminal": True,
            "proof_reason": reason,
            "confirmed_at": iso_now(),
        }

    def _finish(self, run: dict, exited: bool) -> None:
        run_id = run["experiment_run_id"]
        requested_reason = self._stop_reasons.get(run_id)
        if requested_reason or run["research_id"] in self._stopped_projects:
            run["state"] = (
                "cancelled" if run["research_id"] in self._stopped_projects or requested_reason == "control_lost" else "early_stopped"
            )
            run["stop_reason"] = requested_reason or "user_requested"
        # Tombstone becomes effective in memory before any blocking persistence.
        self._cancelled.add(run_id)
        actual_exited = exited
        terminal_state = run["state"]
        process = self._processes.get(run_id)
        if process and hasattr(process, "memory_snapshot"):
            try:
                run["memory_observation"] = process.memory_snapshot()
            except OSError:
                pass  # no verified limit evidence means no automatic expansion
        oom = host_memory_failure(run)
        if oom:
            run["oom_evidence"] = oom
        metrics = read_metrics(run)
        if metrics is not None:
            run.update(metrics_snapshot=metrics, metrics_sampled_at=iso_now(), metrics_numeric_status=numeric_status(metrics))
        record = {
            "kind": "cancel",
            "record_id": f"cancel-{run_id}",
            "experiment_run_id": run_id,
            "research_id": run["research_id"],
            "start_operation_id": run["start_operation_id"],
            "cancelled_at": iso_now(),
        }
        try:
            self.journal.append(record).result(timeout=5)
        except Exception:
            exited = False  # no durable terminal proof, preserve isolation
        with self._state_lock:
            # Publish terminal status only after its authoritative record and lifecycle
            # event commit together. Callers must not outrun durable evidence.
            self._operations.setdefault(run_id, {}).update(
                run,
                state="reconciling",
                terminal_state=terminal_state,
                reconciliation_pending=True,
                process_tree_exited=actual_exited,
            )
        if exited:
            proof = self._proof(run, run.get("recovery_proof_reason", "process_tree_exited"))
            proof["run_details"] = {
                key: run[key]
                for key in (
                    "pid",
                    "process_create_time",
                    "process_backend",
                    "started_at",
                    "exit_code",
                    "log_path",
                    "error",
                    "heartbeat_at",
                    "resource_sample",
                    "metrics_snapshot",
                    "metrics_sampled_at",
                    "metrics_numeric_status",
                    "memory_observation",
                    "oom_evidence",
                )
                if key in run
            }
            try:
                final = self.service.release(proof, run["state"], run.get("stop_reason"))
                with self._state_lock:
                    self._operations[run_id].update(final, reconciliation_pending=True, process_tree_exited=True)
                self.control.complete_execution(run_id)
                with self._state_lock:
                    self._operations[run_id]["reconciliation_pending"] = False
                process = self._processes.pop(run_id, None)
                if process:
                    process.close()
            except Exception:
                with self._state_lock:
                    self._operations[run_id].update(
                        reconciliation_pending=True, process_tree_exited=True, terminal_state=terminal_state
                    )
        else:
            with self._state_lock:
                self._operations[run_id].update(
                    state="stopping",
                    reconciliation_pending=True,
                    process_tree_exited=actual_exited,
                    terminal_state=terminal_state,
                )

    def stop_receipt(self, operation_id: str) -> dict:
        with self._state_lock:
            receipt = copy.deepcopy(self._stop_operations.get(operation_id))
        if not receipt:
            return {"operation_id": operation_id, "state": "unknown"}
        return {**receipt, "run": self.status(receipt["experiment_run_id"]), "state": "accepted"}

    def request_stop(self, run_id: str, reason: str = "early_stopped", operation_id: str | None = None) -> dict:
        if operation_id:
            with self._state_lock:
                previous = self._stop_operations.get(operation_id)
                if previous:
                    if previous["experiment_run_id"] != run_id or previous["reason"] != reason:
                        raise ResourceConflict("Stop operation identity belongs to a different request")
                    return self.status(run_id)
                receipt = {
                    "kind": "stop_operation",
                    "record_id": operation_id,
                    "operation_id": operation_id,
                    "experiment_run_id": run_id,
                    "research_id": self._operations.get(run_id, {}).get("research_id", "unknown"),
                    "reason": reason,
                    "accepted_at": iso_now(),
                }
                self.journal.append(receipt).result(timeout=8)
                self._stop_operations[operation_id] = receipt
        # First step is an in-memory latch. It never waits for SQLite/journal.
        self._stop_reasons[run_id] = reason
        self._cancelled.add(run_id)
        with self._creation_lock:
            process = self._processes.get(run_id)
        with self._state_lock:
            run = copy.deepcopy(self._operations.get(run_id))
        if run is None:
            if process is not None:
                threading.Thread(target=process.terminate, daemon=True).start()
            # A cancellation arriving before its start must still forbid that late start.
            self.journal.append(
                {
                    "kind": "cancel",
                    "record_id": f"cancel-{run_id}",
                    "experiment_run_id": run_id,
                    "research_id": "unknown",
                    "cancelled_at": iso_now(),
                }
            )
            return {
                "experiment_run_id": run_id,
                "state": "stopping",
                "start_operation_terminal": False,
                "reconciliation_pending": True,
            }
        if run["state"] in TERMINAL:
            return self.status(run_id)
        run.update(
            state="cancelled"
            if reason in ("user_requested", "time_limit_reached", "control_lost", "control_restarted", "runner_shutdown")
            else "early_stopped",
            stop_reason=reason,
        )

        def clean():
            try:
                exited = process.terminate() if process else True
            except Exception as exc:
                exited = False
                _log_diagnostic("runner_process_terminate_error", experiment_run_id=run_id, error=exc)
            # A start still in its pre-create I/O stage observes cancelled before creating.
            with self._state_lock:
                inflight = self._operations.get(run_id, {}).get("start_inflight")
            if inflight:
                return  # start() itself will finish the cancelled operation and produce proof.
            self._finish(run, exited)

        threading.Thread(target=clean, name=f"runner-stop-{run_id}", daemon=True).start()
        return {**run, "state": "stopping", "process_tree_exited": False}

    def stop_project(self, research_id: str, reason: str = "user_requested") -> dict:
        with self._creation_lock:
            self._stopped_projects.add(research_id)
            self._control_recoveries.pop(research_id, None)
        with self._state_lock:
            ids = [rid for rid, run in self._operations.items() if run.get("research_id") == research_id]
        with self._creation_lock:
            extra_ids = [
                rid
                for rid in self._processes
                if rid not in ids and self._operations.get(rid, {}).get("research_id") == research_id
            ]
        all_ids = [*ids, *extra_ids]
        stop_errors: list[tuple[str, Exception]] = []
        # No business database lookup is needed to stop every registered operation.
        for rid in all_ids:
            try:
                self.request_stop(rid, reason)
            except Exception as exc:
                stop_errors.append((rid, exc))
                _log_diagnostic(
                    "runner_stop_project_run_error",
                    research_id=research_id,
                    run_id=rid,
                    reason=reason,
                    error=exc,
                )
        light_error: Exception | None = None
        if hasattr(self, "light_cpu"):
            try:
                self.light_cpu.stop_project(research_id, reason)
            except Exception as exc:
                light_error = exc
                _log_diagnostic("runner_stop_project_light_cpu_error", research_id=research_id, reason=reason, error=exc)
        with self._creation_lock:
            if light_error is None and not stop_errors:
                self._stop_dispatched.add(research_id)
                self._pending_stop_dispatch.pop(research_id, None)
            else:
                self._pending_stop_dispatch[research_id] = reason
        if research_id not in self._unbound_reconciling:
            self._unbound_reconciling.add(research_id)

            def release_unused():
                try:
                    while not self._shutdown.is_set():
                        try:
                            self.service.cancel_unbound(research_id, reason)
                            return
                        except sqlite3.Error:
                            self._shutdown.wait(0.5)
                except Exception as exc:
                    _log_diagnostic("runner_release_unused_error", research_id=research_id, reason=reason, error=exc)
                finally:
                    self._unbound_reconciling.discard(research_id)

            threading.Thread(target=release_unused, name=f"runner-unbound-{research_id}", daemon=True).start()
        return {"research_id": research_id, "state": "terminating", "run_ids": all_ids}

    def status(self, run_id: str | None = None) -> dict:
        if run_id:
            with self._state_lock:
                run = copy.deepcopy(self._operations.get(run_id))
            if run is None:
                run = self.service.run(run_id)
            return run or {"experiment_run_id": run_id, "state": "unknown"}
        with self._state_lock:
            current = copy.deepcopy(self._operations)
        return {
            "runner_instance_id": self.instance_id,
            "runner_generation": self.generation,
            "control_epoch": self._control_epoch,
            "control_connected": self._control_ok,
            "runs": list(current.values()),
        }

    def collect(self, run_id: str, offset: int = 0, limit: int = 65536) -> dict:
        run = self.status(run_id)
        path = run.get("log_path")
        offset = max(0, int(offset))
        text, next_offset, log_size, log_status = "", offset, 0, "not_created"
        if path:
            try:
                with Path(path).open("rb") as stream:
                    log_size = os.fstat(stream.fileno()).st_size
                    # A replaced/truncated log starts a new readable window rather than staying past EOF.
                    if offset > log_size:
                        offset = 0
                    stream.seek(offset)
                    content = stream.read(min(max(int(limit), 1), 262144, max(0, log_size - offset)))
                    next_offset = stream.tell()
                    text = content.decode("utf-8", errors="replace")
                    log_status = "available"
            except FileNotFoundError:
                pass  # A process-creation failure can legitimately have no stdout file.
        artifacts = [{"path": path, "kind": "stdout_stderr", "complete": run.get("state") in TERMINAL}] if log_status == "available" else []
        metrics = None
        if run.get("cwd"):
            base = Path(run["cwd"]).resolve()
            for candidate in base.rglob("*"):
                if len(artifacts) >= 200:
                    break
                try:
                    resolved = candidate.resolve()
                    resolved.relative_to(base)
                    if not resolved.is_file():
                        continue
                    size = resolved.stat().st_size
                    artifacts.append(
                        {
                            "path": str(resolved),
                            "relative_path": str(resolved.relative_to(base)),
                            "size_bytes": size,
                            "kind": "experiment_artifact",
                            "complete": run.get("state") in TERMINAL,
                        }
                    )
                    if resolved.name == "metrics.json" and size <= 1048576:
                        metrics = scientific_loads(resolved.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    continue
        return {
            "run": run,
            "text": text,
            "offset": offset,
            "next_offset": next_offset,
            "log_size": log_size,
            "has_more": next_offset < log_size,
            "log_status": log_status,
            "artifacts": artifacts,
            "metrics": metrics,
        }

    def _retry_pending_stops(self) -> None:
        with self._creation_lock:
            pending = list(self._pending_stop_dispatch.items())
        for rid, reason in pending:
            try:
                self.stop_project(rid, reason)
            except Exception as exc:
                _log_diagnostic("runner_retry_stop_project_error", research_id=rid, reason=reason, error=exc)

    def _deadlines(self) -> None:
        # A contended business write or slow control request cannot delay the local clock.
        while not self._shutdown.wait(0.1):
            try:
                try:
                    self.light_cpu.expire_due()
                except Exception as exc:
                    _log_diagnostic("runner_deadlines_light_cpu_error", error=exc)
                with self._state_lock:
                    expired = {
                        run["research_id"]
                        for run in self._operations.values()
                        if run.get("state") not in TERMINAL
                        and run.get("deadline_at") is not None
                        and run.get("deadline_at", 0) <= time.time()
                    }
                for rid in expired:
                    if rid not in self._stop_dispatched:
                        try:
                            self.stop_project(rid, "time_limit_reached")
                        except Exception as exc:
                            _log_diagnostic("runner_deadlines_stop_project_error", research_id=rid, error=exc)
                self._retry_pending_stops()
            except Exception as exc:
                _log_diagnostic("runner_deadlines_loop_error", error=exc)

    def _sample(self, run: dict) -> None:
        try:
            import psutil

            parent = psutil.Process(run["pid"])
            if abs(parent.create_time() - run["process_create_time"]) >= 0.02:
                return
            processes = [parent, *parent.children(recursive=True)]
            cpu, rss, count = 0.0, 0, 0
            for process in processes:
                try:
                    timing = process.cpu_times()
                    cpu += timing.user + timing.system
                    rss += process.memory_info().rss
                    count += 1
                except psutil.Error:
                    pass
            heartbeat = {
                "heartbeat_at": iso_now(),
                "resource_sample": {"cpu_seconds": cpu, "memory_rss_bytes": rss, "process_count": count, "sampled_at": iso_now()},
            }
            managed = self._processes.get(run["experiment_run_id"])
            if managed and hasattr(managed, "memory_snapshot"):
                heartbeat["memory_observation"] = managed.memory_snapshot()
            metrics = read_metrics(run)
            if metrics is not None:
                heartbeat.update(
                    metrics_snapshot=metrics,
                    metrics_sampled_at=iso_now(),
                    metrics_numeric_status=numeric_status(metrics),
                )
            run.update(heartbeat)
            with self._state_lock:
                current = self._operations.get(run["experiment_run_id"])
                if current and current.get("state") not in TERMINAL:
                    current.update(heartbeat)
            self.service.update_running(run)
        except Exception:
            # Observability failures retain the reservation and never stop the deadline thread.
            pass

    def _monitor(self) -> None:
        last_control = 0.0
        last_sample: dict[str, float] = {}
        while not self._shutdown.wait(0.1):
            try:
                if time.monotonic() - last_control >= 0.5:
                    last_control = time.monotonic()
                    try:
                        self._connect_control()
                    except Exception:
                        pass  # _connect_control already fenced and interrupted active work.
                self._retry_pending_stops()
                with self._state_lock:
                    operations = [(rid, copy.deepcopy(run)) for rid, run in self._operations.items()]
                for rid, run in operations:
                    try:
                        if run.get("reconciliation_pending") and run.get("process_tree_exited"):
                            run["state"] = run.get("terminal_state", run["state"])
                            self._finish(run, True)
                            continue
                        if run.get("state") in TERMINAL:
                            continue
                        if run.get("deadline_at") is not None and run.get("deadline_at", 0) <= time.time() and run["research_id"] not in self._stop_dispatched:
                            self.stop_project(run["research_id"], "time_limit_reached")
                            continue
                        if run.get("start_inflight"):
                            continue
                        process = self._processes.get(rid)
                        if process:
                            try:
                                code = process.poll()
                                if code is not None:
                                    # Children that outlive the parent must also finish before release.
                                    exited = process.terminate() if process.tree_alive() else True
                                    run.update(state="completed" if code == 0 else "execution_failed", exit_code=code)
                                    self._finish(run, exited)
                                elif time.monotonic() - last_sample.get(rid, 0) >= 5:
                                    last_sample[rid] = time.monotonic()
                                    self._sample(run)
                            except Exception:
                                with self._state_lock:
                                    self._operations[rid].update(state="reconciling", reconciliation_pending=True)
                                self.request_stop(rid, "process_state_unknown")
                    except Exception as exc:
                        _log_diagnostic("runner_monitor_operation_error", experiment_run_id=rid, error=exc)
            except Exception as exc:
                _log_diagnostic("runner_monitor_loop_error", error=exc)

    def close(self) -> None:
        self._shutdown.set()
        if hasattr(self, "light_cpu"):
            self.light_cpu.close()
        with self._state_lock:
            projects = {r["research_id"] for r in self._operations.values()}
        for rid in projects:
            self.stop_project(rid, "runner_shutdown")
        for process in list(self._processes.values()):
            process.terminate()
            process.close()
        self.journal.close()
        try:
            if os.name == "nt":
                import msvcrt

                self._lock_file.seek(0)
                msvcrt.locking(self._lock_file.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(self._lock_file, fcntl.LOCK_UN)
        finally:
            self._lock_file.close()


__all__ = [
    "ControlClient",
    "ControlUnavailable",
    "DurableJournal",
    "HELD",
    "ManagedProcess",
    "ResourceConflict",
    "ResourceService",
    "RunnerClient",
    "RunnerSupervisor",
    "TERMINAL",
    "_canonical",
    "_request",
    "create_app",
    "detect_resources",
    "host_memory_failure",
    "identity_alive",
    "iso_now",
    "main",
    "numeric_status",
    "process_identity",
    "read_metrics",
    "sanitized_environment",
    "scientific_loads",
    "terminate_identity",
    "timestamp",
]

if __name__ == "__main__":
    main()
