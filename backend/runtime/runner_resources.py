"""Shared transactional resource ledger, GPU/CPU admission, and run records."""
from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
import sqlite3
import sys
import time
import uuid
from pathlib import Path
from typing import Any

from .control import ControlUnavailable, _canonical, iso_now, timestamp
from .processes import detect_resources as _default_detect_resources
from .scientific_json import loads as scientific_loads
from .scientific_json import numeric_status

detect_resources = _default_detect_resources

HELD = ("granted", "starting", "running", "reconciling", "stopping", "releasing")
TERMINAL = ("completed", "early_stopped", "execution_failed", "cancelled", "interrupted")
DEFAULT_OS_MEMORY_RESERVE_CAP_BYTES = 4 * 1024**3
DEFAULT_OS_MEMORY_RESERVE_RATIO = 0.15
REALISTIC_HOST_RAM_THRESHOLD_BYTES = 1024**3


def _detect_resources_patched() -> bool:
    if detect_resources is not _default_detect_resources:
        return True
    runner_mod = sys.modules.get("backend.runtime.runner")
    if runner_mod is not None:
        runner_fn = getattr(runner_mod, "detect_resources", None)
        if runner_fn is not None and runner_fn is not _default_detect_resources:
            return True
    return False


def compute_os_memory_reserve(capacity: dict) -> int:
    """Compute host OS stability reserve for memory admission."""
    memory_total = max(0, int(capacity["memory_total_bytes"]))
    env_override = os.environ.get("AUTORESEARCH_OS_MEMORY_RESERVE_BYTES")
    if env_override is not None and env_override.strip() != "":
        return max(0, int(env_override))
    if capacity.get("os_reserve_bytes") is not None:
        return max(0, int(capacity["os_reserve_bytes"]))
    if memory_total >= REALISTIC_HOST_RAM_THRESHOLD_BYTES:
        return min(DEFAULT_OS_MEMORY_RESERVE_CAP_BYTES, int(memory_total * DEFAULT_OS_MEMORY_RESERVE_RATIO))
    return 0


def allocatable_memory_cap(capacity: dict, held_memory_bytes: int = 0) -> int:
    """Compute max allocatable memory: min(total - os_reserve, available + held)."""
    memory_total = max(0, int(capacity["memory_total_bytes"]))
    memory_available = max(0, int(capacity.get("memory_available_bytes", memory_total)))
    held = max(0, int(held_memory_bytes))
    os_reserve = compute_os_memory_reserve(capacity)
    return max(0, min(memory_total - os_reserve, memory_available + held))


def _resolve_detect_resources(data_dir: Path) -> dict:
    if detect_resources is not _default_detect_resources:
        return detect_resources(data_dir)
    runner_mod = sys.modules.get("backend.runtime.runner")
    if runner_mod is not None:
        runner_fn = getattr(runner_mod, "detect_resources", None)
        if runner_fn is not None:
            return runner_fn(data_dir)
    return detect_resources(data_dir)


def host_memory_failure(run: dict) -> dict | None:
    """Only attributable host limit failures can request automatic expansion."""
    if run.get("state") != "execution_failed" or not run.get("exit_code"):
        return None
    memory = run.get("memory_observation") or {}
    limit = int(run.get("memory_bytes") or 0)
    if not limit or memory.get("approved_memory_bytes") != limit:
        return None
    events = memory.get("memory_limit_events", [])
    if events:
        return {
            "kind": "host_memory_limit",
            "source": "windows_job_memory_limit",
            "events": events,
            "approved_memory_bytes": limit,
            "peak_job_memory_bytes": memory.get("peak_job_memory_bytes"),
            "experiment_run_id": run["experiment_run_id"],
        }
    # Notifications are not guaranteed by Windows. A final unhandled host
    # allocation exception and a measured Job commit peak near its cap together
    # form a fallback; a log merely containing OOM or a GPU exception never does.
    if int(memory.get("peak_job_memory_bytes") or 0) < limit * 0.85 or not run.get("log_path"):
        return None
    try:
        with Path(run["log_path"]).open("rb") as stream:
            stream.seek(max(0, os.fstat(stream.fileno()).st_size - 65536))
            tail = stream.read().decode("utf-8", errors="replace").strip()
    except OSError:
        return None
    if "Traceback (most recent call last):" in tail and re.search(
        r"(?:^|\n)(?:MemoryError(?::[^\n]*)?|numpy\.[\w.]*_ArrayMemoryError:[^\n]*)$",
        tail,
    ):
        return {
            "kind": "host_memory_limit",
            "source": "unhandled_host_allocation_exception",
            "approved_memory_bytes": limit,
            "peak_job_memory_bytes": memory["peak_job_memory_bytes"],
            "experiment_run_id": run["experiment_run_id"],
            "log_path": run["log_path"],
        }
    return None


def read_metrics(run: dict) -> dict | list | None:
    if not run.get("cwd"):
        return None
    root = Path(run["cwd"]).resolve()
    target = (root / "metrics.json").resolve()
    try:
        target.relative_to(root)
        if not target.is_file() or target.stat().st_size > 1048576:
            return None
        return scientific_loads(target.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


class ResourceConflict(ValueError):
    pass


class ResourceService:
    """All capacity transitions occur under the business SQLite write lock.

    starting/running reservations are never released by grant expiry. Only a
    Runner terminal proof whose full binding matches the ledger can release them.
    """

    def __init__(self, db_path: str | Path, control: Any, capacity: dict | None = None):
        self.path = Path(db_path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.control = control
        self._custom_capacity = capacity is not None
        self.capacity = capacity or _resolve_detect_resources(self.path.parent)
        with self.connect() as c:
            c.executescript(
                """
            CREATE TABLE IF NOT EXISTS runtime_allocations(
                id TEXT PRIMARY KEY, request_id TEXT UNIQUE NOT NULL, state TEXT NOT NULL, data TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS runtime_runs(
                id TEXT PRIMARY KEY, operation_id TEXT UNIQUE NOT NULL, allocation_id TEXT UNIQUE NOT NULL,
                state TEXT NOT NULL, data TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS runtime_metadata(key TEXT PRIMARY KEY, data TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS runtime_light_jobs(id TEXT PRIMARY KEY,research_id TEXT NOT NULL,state TEXT NOT NULL,data TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS runtime_event_dedup(event_key TEXT PRIMARY KEY,research_id TEXT NOT NULL,event_id TEXT UNIQUE NOT NULL);
            """
            )

    @contextlib.contextmanager
    def connect(self, write: bool = False):
        c = sqlite3.connect(self.path, timeout=3, isolation_level=None)
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA foreign_keys=ON")
        c.execute("PRAGMA journal_mode=WAL")
        try:
            if write:
                c.execute("BEGIN IMMEDIATE")
            yield c
            if write:
                c.commit()
        except BaseException:
            if write:
                c.rollback()
            raise
        finally:
            c.close()

    def _project(self, c, research_id: str, generation: int) -> dict:
        try:
            row = c.execute("SELECT status,data FROM research_projects WHERE id=?", (research_id,)).fetchone()
        except sqlite3.OperationalError as exc:
            raise ResourceConflict("Business store is unavailable; resources remain isolated") from exc
        if row is None:
            raise ResourceConflict("Unknown research project")
        project = json.loads(row["data"])
        if row["status"] in ("terminating", "terminated", "completed", "expired", "paused", "pausing", "quarantined", "blocked"):
            raise ResourceConflict("Project does not permit new experiments")
        if project.get("control_generation", 1) != generation or timestamp(project.get("deadline_at", 0)) <= time.time():
            raise ResourceConflict("Expired project or obsolete control generation")
        return project

    def _frozen_spec(self, c, payload: dict) -> None:
        row = c.execute("SELECT research_id,data FROM documents WHERE kind='spec' AND id=?", (payload["spec_id"],)).fetchone()
        if row is None or row["research_id"] != payload["research_id"]:
            raise ResourceConflict("Frozen experiment plan does not exist in this research")
        spec = json.loads(row["data"])
        from packages.contracts.research import ExperimentSpec

        spec = {key: value for key, value in spec.items() if key in ExperimentSpec.model_fields}
        if spec.get("version") != payload["spec_version"] or hashlib.sha256(_canonical(spec)).hexdigest() != payload["spec_hash"]:
            raise ResourceConflict("Frozen plan version or content hash does not match")
        # New grants bind the research direction and cycle as well as the plan.
        # Old saved requests without these fields retain their historical shape.
        if "direction_epoch" in payload or "cycle_id" in payload:
            line_id = payload.get("line_id")
            row = c.execute(
                "SELECT research_id,data FROM documents WHERE kind='line' AND id=?",
                (f"{payload['research_id']}:{line_id}",),
            ).fetchone()
            if not row or row["research_id"] != payload["research_id"]:
                raise ResourceConflict("Resource request has no matching research line")
            line = json.loads(row["data"])
            if (
                ("direction_epoch" in payload and line.get("direction_epoch") != payload["direction_epoch"])
                or ("cycle_id" in payload and line.get("cycle_id") != payload["cycle_id"])
                or line.get("finish_requested")
                or line.get("direction_stop_epoch") == line.get("direction_epoch")
            ):
                raise ResourceConflict("Research direction or cycle changed before experiment admission")

    def _put_allocation(self, c, allocation: dict) -> None:
        c.execute(
            "INSERT INTO runtime_allocations(id,request_id,state,data) VALUES(?,?,?,?) "
            "ON CONFLICT(id) DO UPDATE SET state=excluded.state,data=excluded.data",
            (allocation["allocation_id"], allocation["resource_request_id"], allocation["state"], json.dumps(allocation)),
        )
        self._document(c, "allocation", allocation["allocation_id"], allocation)

    def _put_run(self, c, run: dict) -> None:
        c.execute(
            "INSERT INTO runtime_runs(id,operation_id,allocation_id,state,data) VALUES(?,?,?,?,?) "
            "ON CONFLICT(id) DO UPDATE SET state=excluded.state,data=excluded.data",
            (run["experiment_run_id"], run["start_operation_id"], run["allocation_id"], run["state"], json.dumps(run)),
        )
        self._document(c, "experiment_run", run["experiment_run_id"], run)

    def _event(self, c, run: dict, event_type: str, suffix: str, payload: dict) -> None:
        key = f"runner:{run['experiment_run_id']}:{event_type}:{suffix}"
        if c.execute("SELECT 1 FROM runtime_event_dedup WHERE event_key=?", (key,)).fetchone():
            return
        event_id = "evt-runner-" + hashlib.sha256(key.encode()).hexdigest()
        seq = c.execute("SELECT COALESCE(MAX(seq),0)+1 FROM events WHERE research_id=?", (run["research_id"],)).fetchone()[0]
        references = {
            "run_id": run["experiment_run_id"],
            "experiment_run_id": run["experiment_run_id"],
            "allocation_id": run["allocation_id"],
            "spec_id": run["spec_id"],
            "spec_version": run["spec_version"],
            "code_version": run.get("code_version"),
            "agent_id": run["implementation_agent_id"],
            "line_id": run.get("line_id"),
            "runner_generation": run["runner_generation"],
            "start_operation_id": run["start_operation_id"],
        }
        event = {
            "schema_version": 1,
            "event_id": event_id,
            "seq": seq,
            "research_id": run["research_id"],
            "type": event_type,
            "occurred_at": iso_now(),
            "agent_id": run["implementation_agent_id"],
            "line_id": run.get("line_id"),
            "payload": {**references, "source_system": "runner", "source_event_id": key, **payload},
        }
        c.execute(
            "INSERT INTO events(research_id,seq,event_id,data) VALUES(?,?,?,?)",
            (run["research_id"], seq, event_id, json.dumps(event, ensure_ascii=False)),
        )
        c.execute("INSERT INTO runtime_event_dedup VALUES(?,?,?)", (key, run["research_id"], event_id))

    def _started_event(self, c, run: dict) -> None:
        if run.get("started_at"):
            self._event(
                c,
                run,
                "experiment.started",
                "start",
                {
                    "state": "running",
                    "started_at": run["started_at"],
                    "pid": run.get("pid"),
                    "process_create_time": run.get("process_create_time"),
                    "deadline_at": run["deadline_at"],
                },
            )

    def _metric_event(self, c, run: dict) -> None:
        if run.get("metrics_snapshot") is not None:
            digest = hashlib.sha256(_canonical(run["metrics_snapshot"])).hexdigest()
            self._event(
                c,
                run,
                "experiment.metric",
                f"metrics:{digest}",
                {
                    "kind": "scientific_metrics",
                    "metrics": run["metrics_snapshot"],
                    "metrics_numeric_status": numeric_status(run["metrics_snapshot"]),
                    "metrics_sha256": digest,
                    "sampled_at": run.get("metrics_sampled_at", iso_now()),
                },
            )
        sample = run.get("resource_sample")
        if sample:
            self._event(
                c,
                run,
                "experiment.metric",
                f"resources:{sample['sampled_at']}",
                {"kind": "resource_sample", "resource_sample": sample, "sampled_at": sample["sampled_at"]},
            )

    def _document(self, c, kind: str, identity: str, payload: dict) -> None:
        # Mirror runtime projections in the application's generic document table.
        exists = c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='documents'").fetchone()
        if exists:
            c.execute(
                "INSERT INTO documents(kind,id,research_id,version,data) VALUES(?,?,?,?,?) "
                "ON CONFLICT(kind,id) DO UPDATE SET version=documents.version+1,data=excluded.data",
                (kind, identity, payload["research_id"], 1, json.dumps(payload)),
            )

    def _held(self, c) -> list[dict]:
        placeholders = ",".join("?" for _ in HELD)
        formal = [json.loads(row[0]) for row in c.execute(f"SELECT data FROM runtime_allocations WHERE state IN ({placeholders})", HELD)]
        light = [
            json.loads(row[0])
            for row in c.execute(
                "SELECT data FROM runtime_light_jobs WHERE state IN ('starting','preparing','prepared','claimed','running','stopping','reconciling','finalizing')"
            )
        ]
        return formal + light

    def _expire(self, c, now: float) -> None:
        for row in c.execute("SELECT data FROM runtime_allocations WHERE state='granted'"):
            allocation = json.loads(row[0])
            if allocation.get("bound_run_id") is None and allocation["grant_expires_at"] <= now:
                allocation.update(state="expired", released_at=iso_now())
                self._put_allocation(c, allocation)

    def _existing_or_new_allocation(self, c, payload: dict, project: dict, request_id: str, required: tuple[str, ...],
                                      cores: int, memory: int, gpu_count: int, gpu_memory: int, now: float) -> tuple[dict, bool]:
        existing = c.execute("SELECT data FROM runtime_allocations WHERE request_id=?", (request_id,)).fetchone()
        if existing:
            allocation = json.loads(existing[0])
            for key in required:
                if allocation[key] != payload[key]:
                    raise ResourceConflict("Idempotency key was reused with changed allocation content")
            for key, value in (
                ("cpu_cores", cores),
                ("memory_bytes", memory),
                ("gpu_count", gpu_count),
                ("gpu_memory_bytes", gpu_memory),
            ):
                if allocation[key] != value:
                    raise ResourceConflict("Idempotency key was reused with changed resource quantities")
            if (
                allocation["state"] == "expired"
                and allocation.get("bound_run_id") is None
                and not allocation.get("stop_reason")
                and not allocation.get("terminal_proof")
                and allocation.get("grant_expires_at", float("inf")) <= now
            ):
                # Renew only a timed-out, never-admitted lease. Rotate both
                # fences so an old start payload can never use the new grant.
                allocation.update(
                    state="queued",
                    grant_revision=allocation["grant_revision"] + 1,
                    fencing_token=uuid.uuid4().hex,
                    gpu_uuids=[],
                )
                for key in ("granted_at", "grant_expires_at", "released_at"):
                    allocation.pop(key, None)
            elif allocation["state"] != "queued":
                return allocation, True
            return allocation, False
        allocation = {
            **payload,
            "allocation_id": uuid.uuid4().hex,
            "resource_request_id": request_id,
            "grant_revision": 1,
            "fencing_token": uuid.uuid4().hex,
            "state": "queued",
            "requested_at": now,
            "control_generation": int(payload.get("control_generation", 1)),
            "deadline_at": timestamp(project["deadline_at"]),
            "cpu_cores": cores,
            "memory_bytes": memory,
            "gpu_count": gpu_count,
            "gpu_memory_bytes": gpu_memory,
            "requested_gpu_uuids": list(payload.get("gpu_uuids", [])),
            "bound_run_id": None,
        }
        return allocation, False

    @staticmethod
    def allocatable_memory_cap(capacity: dict, held_memory_bytes: int = 0) -> int:
        return allocatable_memory_cap(capacity, held_memory_bytes)

    def _capacity_snapshot(self, held: list[dict], physical: dict | None = None) -> dict:
        if not _detect_resources_patched() and self._custom_capacity and "memory_available_bytes" in self.capacity:
            memory_available = max(0, int(self.capacity["memory_available_bytes"]))
        else:
            physical = physical if physical is not None else _resolve_detect_resources(self.path.parent)
            memory_available = max(
                0,
                int(
                    physical.get(
                        "memory_available_bytes",
                        self.capacity.get("memory_available_bytes", self.capacity["memory_total_bytes"]),
                    )
                ),
            )
        held_memory_bytes = sum(int(item.get("memory_bytes") or 0) for item in held)
        os_reserve = compute_os_memory_reserve(self.capacity)
        merged = {
            **self.capacity,
            "memory_available_bytes": memory_available,
            "os_reserve_bytes": os_reserve,
            "held_memory_bytes": held_memory_bytes,
        }
        merged["allocatable_memory_bytes"] = allocatable_memory_cap(merged, held_memory_bytes)
        return merged

    def _higher_priority_waiting(self, c, allocation: dict, held: list[dict], free_gpus: list[dict],
                                 used_cpu: int, used_memory: int, memory_available: int,
                                 allocatable_cap: int, now: float) -> bool:
        waiting = [json.loads(row[0]) for row in c.execute("SELECT data FROM runtime_allocations WHERE state='queued'")]
        score = float(allocation.get("priority", 0)) + (now - allocation["requested_at"]) / 30
        for other in waiting:
            if other["allocation_id"] == allocation["allocation_id"]:
                continue
            try:
                other_project = self._project(c, other["research_id"], other["control_generation"])
                self._frozen_spec(c, other)
                other_config = other_project.get("config_snapshot", {}).get("team", {})
                other_max = max(1, int(other_config.get("experiment_concurrency", 1)))
                if sum(not item.get("light_cpu") and item["research_id"] == other["research_id"] for item in held) >= other_max:
                    continue
            except ResourceConflict:
                # Revalidate the same frozen plan/direction as admission.
                # Ineligible requests retain their record and queue age for
                # recovery, but cannot hold up currently runnable work.
                continue
            other_score = float(other.get("priority", 0)) + (now - other["requested_at"]) / 30
            other_requested = other.get("requested_gpu_uuids", other.get("gpu_uuids", []))
            other_devices = [
                g
                for g in free_gpus
                if g["memory_free_bytes"] >= other.get("gpu_memory_bytes", 0)
                and (not other_requested or g["uuid"] in other_requested)
            ]
            if (
                other_score > score
                and used_cpu + other["cpu_cores"] <= self.capacity["cpu_cores"]
                and used_memory + other["memory_bytes"] <= allocatable_cap
                and other["memory_bytes"] <= memory_available
                and len(other_devices) >= other.get("gpu_count", 0)
            ):
                return True
        return False

    def request_allocation(self, payload: dict) -> dict:
        required = ("research_id", "implementation_agent_id", "spec_id", "spec_version", "spec_hash")
        if any(not payload.get(key) for key in required):
            raise ResourceConflict("Frozen spec and original Implementation identity are required")
        rid = payload["research_id"]
        generation = int(payload.get("control_generation", 1))
        if not self.control.allows_progress(rid, generation):
            raise ControlUnavailable("Independent control gate denied allocation")
        request_id = str(payload.get("resource_request_id") or payload.get("request_id") or uuid.uuid4().hex)
        cores = int(payload.get("cpu_cores", 1))
        memory = int(payload.get("memory_bytes", 268435456))
        gpu_count = int(payload.get("gpu_count", len(payload.get("gpu_uuids", []))))
        gpu_memory = int(payload.get("gpu_memory_bytes", 0))
        if cores < 1 or memory < 1 or gpu_count < 0 or gpu_memory < 0:
            raise ResourceConflict("Resource quantities must be positive (GPU count may be zero)")
        physical = _resolve_detect_resources(self.path.parent)
        with self.connect(write=True) as c:
            now = time.time()  # authoritative time after acquiring write lock
            project = self._project(c, rid, generation)
            self._frozen_spec(c, payload)
            self._expire(c, now)
            allocation, done = self._existing_or_new_allocation(
                c, payload, project, request_id, required, cores, memory, gpu_count, gpu_memory, now
            )
            if done:
                return allocation
            held = self._held(c)
            snapshot = self._capacity_snapshot(held, physical)
            memory_available = snapshot["memory_available_bytes"]
            held_memory_bytes = snapshot["held_memory_bytes"]
            os_reserve = snapshot["os_reserve_bytes"]
            allocatable_cap = snapshot["allocatable_memory_bytes"]
            used_cpu = sum(a["cpu_cores"] for a in held)
            used_memory = held_memory_bytes
            used_gpu = {gpu for a in held for gpu in a.get("gpu_uuids", [])}
            requested_gpus = allocation.get("requested_gpu_uuids", payload.get("gpu_uuids", []))
            allowed_gpus = {g["uuid"] for g in self.capacity.get("gpus", [])}
            free_gpus = [
                g
                for g in physical.get("gpus", [])
                if g["uuid"] in allowed_gpus
                and g["uuid"] not in used_gpu
                and g.get("occupancy_known", False)
                and not g.get("process_ids")
            ]
            available = [
                g
                for g in free_gpus
                if g["uuid"] not in used_gpu
                and g["memory_free_bytes"] >= gpu_memory
                and g.get("occupancy_known", False)
                and not g.get("process_ids")
                and (not requested_gpus or g["uuid"] in requested_gpus)
            ]
            fits = (
                used_cpu + cores <= self.capacity["cpu_cores"]
                and used_memory + memory <= allocatable_cap
                and memory <= memory_available
            )
            fits = fits and len(available) >= gpu_count
            config = project.get("config_snapshot", project.get("config", {}))
            if isinstance(config, dict):
                config = config.get("team", config)
            maximum = int(config.get("experiment_concurrency", 1)) if isinstance(config, dict) else 1
            fits = fits and sum(not item.get("light_cpu") and item["research_id"] == rid for item in held) < max(maximum, 1)
            # Aging plus explicit priority: a fitting older request may not be bypassed indefinitely.
            if self._higher_priority_waiting(
                c, allocation, held, free_gpus, used_cpu, used_memory, memory_available, allocatable_cap, now
            ):
                fits = False
            impossible = (
                cores > self.capacity["cpu_cores"]
                or memory > allocatable_cap
                or gpu_count > len(self.capacity.get("gpus", []))
            )
            if impossible:
                if memory > allocatable_cap:
                    reason = (
                        f"申请内存超过当前可分配上限，请调整批次大小或分块策略："
                        f"requested={memory} bytes, allocatable_memory_bytes={allocatable_cap}, "
                        f"held_memory_bytes={held_memory_bytes}, memory_available_bytes={memory_available}, "
                        f"os_reserve_bytes={os_reserve}"
                    )
                else:
                    reason = "申请超过机器总容量，请调整执行资源"
                allocation.update(
                    state="unsatisfiable",
                    waiting_reason=reason,
                    capacity=snapshot,
                    allocatable_memory_bytes=allocatable_cap,
                    held_memory_bytes=held_memory_bytes,
                )
                allocation.pop("queue_reason", None)
            elif fits:
                allocation.update(
                    state="granted",
                    granted_at=now,
                    grant_expires_at=min(now + 30, allocation["deadline_at"]),
                    gpu_uuids=[g["uuid"] for g in available[:gpu_count]],
                )
                allocation.pop("waiting_reason", None)
                allocation.pop("queue_reason", None)
            else:
                allocation["waiting_reason"] = "等待可用资源" if not gpu_count or self.capacity.get("gpus") else "无可用 GPU"
                allocation["queue_reason"] = "waiting_autoresearch_peers"
            self._put_allocation(c, allocation)
            return allocation

    def begin_start(self, payload: dict, runner_instance_id: str, runner_generation: str) -> dict:
        run_id = payload.get("experiment_run_id") or payload.get("run_id")
        op_id = payload.get("start_operation_id")
        if not run_id or not op_id or not payload.get("code_version"):
            raise ResourceConflict("Unique run/start operation and actual code version are required")
        with self.connect(write=True) as c:
            now = time.time()
            row = c.execute("SELECT data FROM runtime_allocations WHERE id=?", (payload.get("allocation_id"),)).fetchone()
            if row is None:
                raise ResourceConflict("Unknown resource allocation")
            allocation = json.loads(row[0])
            self._project(c, allocation["research_id"], allocation["control_generation"])
            self._frozen_spec(c, allocation)
            for key in ("research_id", "implementation_agent_id", "spec_id", "spec_version", "spec_hash", "grant_revision", "fencing_token"):
                if allocation.get(key) != payload.get(key):
                    raise ResourceConflict(f"Allocation binding mismatch: {key}")
            existing = c.execute("SELECT data FROM runtime_runs WHERE id=?", (run_id,)).fetchone()
            if existing:
                run = json.loads(existing[0])
                if any(
                    run.get(k) != v
                    for k, v in {
                        "allocation_id": allocation["allocation_id"],
                        "start_operation_id": op_id,
                        "runner_instance_id": runner_instance_id,
                        "runner_generation": runner_generation,
                    }.items()
                ):
                    raise ResourceConflict("Run identity is permanently bound to its original start operation")
                return run
            if allocation["state"] != "granted" or allocation.get("bound_run_id") or allocation.get("grant_expires_at", 0) <= now:
                raise ResourceConflict("Grant expired, already bound, or no longer startable")
            binding = {
                "bound_run_id": run_id,
                "runner_instance_id": runner_instance_id,
                "runner_generation": runner_generation,
                "start_operation_id": op_id,
                "admitted_at": now,
            }
            allocation.update(**binding, state="starting")
            run = {
                **allocation,
                "experiment_run_id": run_id,
                "run_id": run_id,
                "state": "starting",
                "code_version": payload["code_version"],
                "command": payload.get("command"),
                "cwd": payload.get("cwd"),
                "input_dir": payload.get("input_dir"),
                "pid": None,
                "process_create_time": None,
                "verification_status": "verification_pending",
            }
            self._put_allocation(c, allocation)
            self._put_run(c, run)
            return run

    def update_running(self, run: dict) -> dict:
        with self.connect(write=True) as c:
            allocation = json.loads(c.execute("SELECT data FROM runtime_allocations WHERE id=?", (run["allocation_id"],)).fetchone()[0])
            current = json.loads(c.execute("SELECT data FROM runtime_runs WHERE id=?", (run["experiment_run_id"],)).fetchone()[0])
            if current["state"] in TERMINAL or allocation["state"] in ("released", "expired"):
                return current
            if current["runner_generation"] != run["runner_generation"]:
                raise ResourceConflict("Obsolete Runner generation")
            allocation["state"] = run["state"]
            self._put_allocation(c, allocation)
            self._put_run(c, run)
            self._started_event(c, run)
            self._metric_event(c, run)
            return run

    def release(self, proof: dict, final_state: str, reason: str | None = None) -> dict:
        if final_state not in TERMINAL:
            raise ResourceConflict("Resource release requires an explicit terminal execution state")
        if not proof.get("process_tree_exited") or not proof.get("start_operation_terminal"):
            raise ResourceConflict("Resource release requires process exit and irrevocably terminal start proof")
        with self.connect(write=True) as c:
            row = c.execute("SELECT data FROM runtime_allocations WHERE id=?", (proof["allocation_id"],)).fetchone()
            allocation = json.loads(row[0])
            for key in ("allocation_id", "grant_revision", "runner_generation", "start_operation_id"):
                if proof.get(key) != allocation.get(key):
                    raise ResourceConflict("Terminal proof does not match resource binding")
            if proof.get("experiment_run_id") != allocation.get("bound_run_id"):
                raise ResourceConflict("Terminal proof is for a different run")
            current = json.loads(c.execute("SELECT data FROM runtime_runs WHERE id=?", (proof["experiment_run_id"],)).fetchone()[0])
            if allocation["state"] == "released":
                return current
            mutable = (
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
            details = proof.get("run_details", {})
            current.update({key: details[key] for key in mutable if key in details})
            current.update(state=final_state, terminal_proof=proof, stop_reason=reason, ended_at=iso_now())
            allocation.update(state="released", released_at=iso_now(), terminal_proof=proof)
            self._put_run(c, current)
            self._put_allocation(c, allocation)
            self._started_event(c, current)
            self._metric_event(c, current)
            event_type = "experiment.failed" if final_state in ("execution_failed", "interrupted") else "experiment.stopped"
            self._event(
                c,
                current,
                event_type,
                "terminal",
                {
                    "state": final_state,
                    "exit_code": current.get("exit_code"),
                    "stop_reason": reason,
                    "error": current.get("error"),
                    "ended_at": current["ended_at"],
                    "process_tree_exited": True,
                },
            )
            return current

    def run(self, run_id: str) -> dict | None:
        with self.connect() as c:
            row = c.execute("SELECT data FROM runtime_runs WHERE id=?", (run_id,)).fetchone()
            return json.loads(row[0]) if row else None

    def cancel_unbound(self, research_id: str, reason: str) -> None:
        with self.connect(write=True) as c:
            for row in c.execute("SELECT data FROM runtime_allocations WHERE state IN ('queued','granted')").fetchall():
                allocation = json.loads(row[0])
                if allocation["research_id"] != research_id or allocation.get("bound_run_id") is not None:
                    continue
                # Same write lock as begin_start: an expired unbound token can never admit a process.
                allocation.update(
                    state="expired",
                    released_at=iso_now(),
                    stop_reason=reason,
                    terminal_proof={
                        "allocation_id": allocation["allocation_id"],
                        "grant_revision": allocation["grant_revision"],
                        "never_admitted": True,
                        "start_operation_terminal": True,
                        "process_tree_exited": True,
                    },
                )
                self._put_allocation(c, allocation)

    def light_jobs(self) -> list[dict]:
        with self.connect() as c:
            return [json.loads(row[0]) for row in c.execute("SELECT data FROM runtime_light_jobs")]

    def reserve_light(self, job: dict) -> dict:
        with self.connect(write=True) as c:
            self._project(c, job["research_id"], job["control_generation"])
            old = c.execute("SELECT data FROM runtime_light_jobs WHERE id=?", (job["execution_id"],)).fetchone()
            if old:
                previous = json.loads(old[0])
                if previous["content_hash"] != job["content_hash"]:
                    raise ResourceConflict("Lightweight execution ID was reused with changed content")
                return previous
            held = self._held(c)
            # Lightweight work shares CPU time; idle cores are not an admission requirement.
            if sum(v["memory_bytes"] for v in held) + job["memory_bytes"] > self.capacity["memory_total_bytes"]:
                raise ResourceConflict("轻量计算内存当前繁忙")
            c.execute(
                "INSERT INTO runtime_light_jobs VALUES(?,?,?,?)",
                (job["execution_id"], job["research_id"], job["state"], json.dumps(job)),
            )
            self._document(c, "light_cpu", job["execution_id"], job)
            return job

    def update_light(self, job: dict, terminal_proof: bool = False) -> None:
        with self.connect(write=True) as c:
            row = c.execute("SELECT data FROM runtime_light_jobs WHERE id=?", (job["execution_id"],)).fetchone()
            if not row:
                raise ResourceConflict("Unknown lightweight reservation")
            current = json.loads(row[0])
            if current["state"] in TERMINAL and (job["state"] != current["state"] or not terminal_proof):
                return
            if job["state"] in TERMINAL and not terminal_proof:
                raise ResourceConflict("Lightweight reservation requires process tree exit proof")
            c.execute(
                "UPDATE runtime_light_jobs SET state=?,data=? WHERE id=?",
                (job["state"], json.dumps(job), job["execution_id"]),
            )
            self._document(c, "light_cpu", job["execution_id"], job)

    def record_light_cancellation(self, job: dict) -> dict:
        """Fence a delayed admission without allocating memory or requiring progress."""
        if job.get("state") != "cancelled" or job.get("process_creation_started") is not False:
            raise ResourceConflict("Pre-admission cancellation requires a never-launched tombstone")
        with self.connect(write=True) as c:
            row = c.execute("SELECT data FROM runtime_light_jobs WHERE id=?", (job["execution_id"],)).fetchone()
            if row:
                previous = json.loads(row[0])
                if previous["content_hash"] != job["content_hash"]:
                    raise ResourceConflict("Lightweight execution ID was reused with changed content")
                return previous
            c.execute(
                "INSERT INTO runtime_light_jobs VALUES(?,?,?,?)",
                (job["execution_id"], job["research_id"], job["state"], json.dumps(job)),
            )
            self._document(c, "light_cpu", job["execution_id"], job)
            return job

    def runs(self) -> list[dict]:
        with self.connect() as c:
            return [json.loads(row[0]) for row in c.execute("SELECT data FROM runtime_runs")]

    def resources(self) -> dict:
        with self.connect() as c:
            held = self._held(c)
            snapshot = self._capacity_snapshot(held)
            allocatable_cap = snapshot["allocatable_memory_bytes"]
            held_memory_bytes = snapshot["held_memory_bytes"]
            os_reserve_bytes = snapshot["os_reserve_bytes"]
            memory_available = snapshot["memory_available_bytes"]
            allocations = []
            for row in c.execute("SELECT data FROM runtime_allocations"):
                alloc = json.loads(row[0])
                if alloc.get("state") == "queued":
                    requested = int(alloc.get("memory_bytes") or 0)
                    if requested > allocatable_cap or (held_memory_bytes <= 0 and requested > memory_available):
                        alloc["queue_reason"] = "external_memory_pressure"
                    else:
                        alloc.setdefault("queue_reason", "waiting_autoresearch_peers")
                allocations.append(alloc)
            return {
                "capacity": snapshot,
                "allocatable_memory_bytes": allocatable_cap,
                "held_memory_bytes": held_memory_bytes,
                "os_reserve_bytes": os_reserve_bytes,
                "allocations": allocations,
            }
