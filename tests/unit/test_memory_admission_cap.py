"""Regression tests for P0.10 allocatable memory cap, OOM retry ceiling, and Watchdog starvation awareness."""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from backend.graphs.engine import ResearchEngine
from backend.persistence.store import Store
from backend.runtime.control import ControlSupervisor
from backend.runtime.runner_resources import ResourceService, allocatable_memory_cap
from backend.runtime.watchdog import WatchdogService
from backend.services.credentials import CredentialService
from packages.contracts.research import ExperimentSpec, digest

MIB = 1024**2
GIB = 1024**3


def _make_project_and_spec(store: Store, name: str, *, team_concurrency: int = 1):
    project = store.start_project(
        store.create_project(
            {
                "client_request_id": name,
                "topic": name,
                "mode": "demo",
                "max_runtime_seconds": 3600,
                "team": {
                    "n": 1,
                    "m1": 1,
                    "m2": 1,
                    "boss_members": 1,
                    "k": 2,
                    "experiment_concurrency": team_concurrency,
                },
            }
        )["id"]
    )
    store.update_line(project["id"], "line-01", direction_epoch=1, cycle_id="cycle-1")
    spec = ExperimentSpec(
        spec_id=f"spec-{name}",
        version=1,
        question=name,
        fixed={},
        metrics=["loss"],
        deadline_at=project["deadline_at"],
        discussion_protocol=2,
    )
    store.put("spec", spec.spec_id, spec.model_dump(), project["id"])
    return project, spec


def _request_payload(project: dict, spec: ExperimentSpec, request_id: str, memory_bytes: int, **extra) -> dict:
    return {
        "research_id": project["id"],
        "resource_request_id": request_id,
        "implementation_agent_id": "line-01/implementation",
        "line_id": "line-01",
        "spec_id": spec.spec_id,
        "spec_version": spec.version,
        "spec_hash": digest(spec.model_dump()),
        "direction_epoch": 1,
        "cycle_id": "cycle-1",
        "control_generation": 1,
        "cpu_cores": 1,
        "memory_bytes": memory_bytes,
        "gpu_count": 0,
        **extra,
    }


def test_allocatable_memory_cap_formula_and_os_reserve(monkeypatch):
    monkeypatch.delenv("AUTORESEARCH_OS_MEMORY_RESERVE_BYTES", raising=False)

    # 16 GiB total -> os_reserve = min(4 GiB, int(16 GiB * 0.15)) = 2.4 GiB
    os_reserve_16g = int(16 * GIB * 0.15)
    assert allocatable_memory_cap(
        {"memory_total_bytes": 16 * GIB, "memory_available_bytes": 10 * GIB},
        held_memory_bytes=2 * GIB,
    ) == 12 * GIB
    assert allocatable_memory_cap(
        {"memory_total_bytes": 16 * GIB, "memory_available_bytes": 15 * GIB},
        held_memory_bytes=0,
    ) == 16 * GIB - os_reserve_16g

    # 64 GiB total -> os_reserve capped at 4 GiB
    assert allocatable_memory_cap(
        {"memory_total_bytes": 64 * GIB, "memory_available_bytes": 62 * GIB},
        held_memory_bytes=0,
    ) == 60 * GIB

    # Synthetic small capacities (< 1 GiB) preserve 0 reserve unless overridden
    assert allocatable_memory_cap({"memory_total_bytes": 128 * MIB, "memory_available_bytes": 128 * MIB}, 0) == 128 * MIB
    assert allocatable_memory_cap(
        {"memory_total_bytes": 128 * MIB, "memory_available_bytes": 128 * MIB, "os_reserve_bytes": 32 * MIB}, 0
    ) == 96 * MIB

    # Env override and lower-bound clamp at 0
    monkeypatch.setenv("AUTORESEARCH_OS_MEMORY_RESERVE_BYTES", str(4 * GIB))
    assert allocatable_memory_cap({"memory_total_bytes": 16 * GIB, "memory_available_bytes": 15 * GIB}, 0) == 12 * GIB
    monkeypatch.setenv("AUTORESEARCH_OS_MEMORY_RESERVE_BYTES", str(32 * GIB))
    assert allocatable_memory_cap({"memory_total_bytes": 16 * GIB, "memory_available_bytes": 15 * GIB}, 0) == 0


def test_admission_allows_peer_wait_within_cap_and_rejects_external_starvation(tmp_path, monkeypatch):
    monkeypatch.delenv("AUTORESEARCH_OS_MEMORY_RESERVE_BYTES", raising=False)
    store = Store(tmp_path)
    physical = {"cpu_cores": 4, "memory_total_bytes": 16 * GIB, "memory_available_bytes": 12 * GIB, "gpus": []}
    monkeypatch.setattr("backend.runtime.runner_resources.detect_resources", lambda *_: dict(physical))
    service = ResourceService(store.path, SimpleNamespace(allows_progress=lambda *_: True), dict(physical))

    p_peer, s_peer = _make_project_and_spec(store, "peer")
    p_wait, s_wait = _make_project_and_spec(store, "waiter")
    p_big, s_big = _make_project_and_spec(store, "too-big")

    # Peer takes 4 GiB; physical available drops to 2 GiB due to external host load (10 GiB used elsewhere).
    peer_grant = service.request_allocation(_request_payload(p_peer, s_peer, "peer-req", 4 * GIB))
    assert peer_grant["state"] == "granted"
    physical["memory_available_bytes"] = 2 * GIB

    # allocatable_cap = min(16 GiB - 2.4 GiB, 2 GiB + 4 GiB) = 6 GiB.
    res = service.resources()
    assert res["held_memory_bytes"] == 4 * GIB
    assert res["os_reserve_bytes"] == int(16 * GIB * 0.15)
    assert res["allocatable_memory_bytes"] == 6 * GIB
    assert res["capacity"]["allocatable_memory_bytes"] == 6 * GIB
    assert res["capacity"]["held_memory_bytes"] == 4 * GIB

    # 5 GiB > available (2 GiB) but <= allocatable_cap (6 GiB): peer wait is allowed -> queued.
    queued = service.request_allocation(_request_payload(p_wait, s_wait, "wait-req", 5 * GIB))
    assert queued["state"] == "queued"
    assert queued["queue_reason"] == "waiting_autoresearch_peers"

    # 7 GiB <= memory_total (16 GiB) but > allocatable_cap (6 GiB): immediate unsatisfiable!
    rejected = service.request_allocation(_request_payload(p_big, s_big, "big-req", 7 * GIB))
    assert rejected["state"] == "unsatisfiable"
    assert rejected["allocatable_memory_bytes"] == 6 * GIB
    assert rejected["held_memory_bytes"] == 4 * GIB
    assert "allocatable_memory_bytes=6442450944" in rejected["waiting_reason"]
    assert "held_memory_bytes=4294967296" in rejected["waiting_reason"]


def test_queued_allocation_transitions_when_external_memory_drops(tmp_path, monkeypatch):
    monkeypatch.delenv("AUTORESEARCH_OS_MEMORY_RESERVE_BYTES", raising=False)
    store = Store(tmp_path)
    physical = {"cpu_cores": 4, "memory_total_bytes": 16 * GIB, "memory_available_bytes": 8 * GIB, "gpus": []}
    monkeypatch.setattr("backend.runtime.runner_resources.detect_resources", lambda *_: dict(physical))
    service = ResourceService(store.path, SimpleNamespace(allows_progress=lambda *_: True), dict(physical))

    p_peer, s_peer = _make_project_and_spec(store, "peer-drop")
    p_wait, s_wait = _make_project_and_spec(store, "wait-drop")

    assert service.request_allocation(_request_payload(p_peer, s_peer, "peer-req", 4 * GIB))["state"] == "granted"
    physical["memory_available_bytes"] = 4 * GIB
    wait_req = _request_payload(p_wait, s_wait, "wait-req", 6 * GIB)
    queued = service.request_allocation(wait_req)
    assert queued["state"] == "queued"
    assert queued["queue_reason"] == "waiting_autoresearch_peers"

    # External host process consumes 3 GiB while queued -> available=1 GiB, allocatable_cap=5 GiB < 6 GiB.
    physical["memory_available_bytes"] = 1 * GIB
    snapshot = service.resources()
    queued_view = next(a for a in snapshot["allocations"] if a["allocation_id"] == queued["allocation_id"])
    assert queued_view["queue_reason"] == "external_memory_pressure"
    assert snapshot["allocatable_memory_bytes"] == 5 * GIB

    # Re-polling admission immediately rejects as unsatisfiable instead of deadlocking.
    updated = service.request_allocation(wait_req)
    assert updated["state"] == "unsatisfiable"
    assert updated["allocatable_memory_bytes"] == 5 * GIB


def test_light_cpu_held_memory_counts_toward_held_by_autoresearch(tmp_path, monkeypatch):
    monkeypatch.delenv("AUTORESEARCH_OS_MEMORY_RESERVE_BYTES", raising=False)
    store = Store(tmp_path)
    physical = {"cpu_cores": 4, "memory_total_bytes": 16 * GIB, "memory_available_bytes": 4 * GIB, "gpus": []}
    monkeypatch.setattr("backend.runtime.runner_resources.detect_resources", lambda *_: dict(physical))
    service = ResourceService(store.path, SimpleNamespace(allows_progress=lambda *_: True), dict(physical))

    project, _ = _make_project_and_spec(store, "light-holder")
    service.reserve_light(
        {
            "execution_id": "light-1",
            "research_id": project["id"],
            "control_generation": 1,
            "state": "running",
            "cpu_cores": 1,
            "memory_bytes": 1 * GIB,
            "content_hash": "abc",
            "light_cpu": True,
        }
    )
    res = service.resources()
    assert res["held_memory_bytes"] == 1 * GIB
    assert res["allocatable_memory_bytes"] == 5 * GIB


@pytest.mark.asyncio
async def test_memory_retry_decision_caps_at_allocatable_memory_bytes(tmp_path):
    store = Store(tmp_path)
    project, spec = _make_project_and_spec(store, "oom-cap")
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(project["id"], project["deadline_at"])
    store.put("implementation", "impl", {"spec_id": spec.spec_id, "cwd": str(tmp_path), "code_version": "v1"}, project["id"])
    state = {
        "research_id": project["id"],
        "line_id": "line-01",
        "spec_id": spec.spec_id,
        "implementation_id": "impl",
        "run_id": "impl:run-1",
        "experiment_attempt": 1,
    }
    allocs = [{"allocation_id": "a-1", "state": "released"}]
    cap_state = {"memory_total_bytes": 16 * GIB, "allocatable_memory_bytes": 6 * GIB}
    runner = SimpleNamespace(resources=lambda: {"capacity": dict(cap_state), "allocations": allocs})
    engine = ResearchEngine(store, control, runner, CredentialService(tmp_path, store), None)
    try:
        run_1 = {
            "experiment_run_id": "impl:run-1",
            "state": "execution_failed",
            "experiment_attempt": 1,
            "memory_bytes": 4 * GIB,
            "allocation_id": "a-1",
            "terminal_proof": {"process_tree_exited": True, "start_operation_terminal": True},
            "oom_evidence": {
                "kind": "host_memory_limit",
                "experiment_run_id": "impl:run-1",
                "approved_memory_bytes": 4 * GIB,
            },
        }
        res_1 = await engine.memory_retry_decision(state, run_1)
        assert res_1 == {"run_route": "retry_memory", "experiment_attempt": 2, "memory_budget_bytes": 6 * GIB}
        stored_1 = store.get("memory_retry", "impl:run-1")
        assert stored_1["allocatable_memory_bytes"] == 6 * GIB
        assert stored_1["target_memory_bytes"] == 6 * GIB

        # Attempt 2 OOMs at 6 GiB while allocatable_cap is still 6 GiB (or even dropped to 5 GiB) -> package!
        cap_state["allocatable_memory_bytes"] = 5 * GIB
        allocs[:] = [{"allocation_id": "a-2", "state": "released"}]
        state.update(run_id="impl:run-2", experiment_attempt=2)
        run_2 = {
            "experiment_run_id": "impl:run-2",
            "state": "execution_failed",
            "experiment_attempt": 2,
            "memory_bytes": 6 * GIB,
            "allocation_id": "a-2",
            "terminal_proof": {"process_tree_exited": True, "start_operation_terminal": True},
            "oom_evidence": {
                "kind": "host_memory_limit",
                "experiment_run_id": "impl:run-2",
                "approved_memory_bytes": 6 * GIB,
            },
        }
        res_2 = await engine.memory_retry_decision(state, run_2)
        assert res_2 == {"run_route": "package"}
        stored_2 = store.get("memory_retry", "impl:run-2")
        assert stored_2["stop_reason"] == "capacity_limit_reached"
        assert stored_2["allocatable_memory_bytes"] == 5 * GIB
    finally:
        await engine.close()
        control.close()


@pytest.mark.asyncio
async def test_watchdog_does_not_misclassify_external_memory_starvation_as_waiting_resources(tmp_path):
    store = Store(tmp_path)
    project, spec = _make_project_and_spec(store, "wd-starve")
    rid = project["id"]
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(rid, project["deadline_at"])
    store.update_line(rid, "line-01", active_spec_id=spec.spec_id, cycle_id="cycle-1", direction_epoch=1)

    clock = [datetime.now(timezone.utc)]
    calls = []

    class Adapter:
        async def execute_turn(self, **kwargs):
            calls.append(kwargs)
            return {"content_markdown": "诊断外部内存饥饿。", "actions": []}

    resources_state = {
        "capacity": {
            "memory_total_bytes": 16 * GIB,
            "memory_available_bytes": 2 * GIB,
            "held_memory_bytes": 4 * GIB,
            "allocatable_memory_bytes": 6 * GIB,
        },
        "allocations": [
            {
                "research_id": rid,
                "line_id": "line-01",
                "direction_epoch": 1,
                "cycle_id": "cycle-1",
                "spec_id": spec.spec_id,
                "allocation_id": "alloc-wait",
                "state": "queued",
                "memory_bytes": 5 * GIB,
            }
        ],
    }
    runner = SimpleNamespace(status=lambda: {"runs": []}, resources=lambda: resources_state)
    engine = SimpleNamespace(store=store, control=control, runner=runner, demo=Adapter(), live=Adapter())
    service = WatchdogService(engine, clock=lambda: clock[0])
    try:
        line = store.get("line", f"{rid}:line-01")
        # 1. Peer-wait (5 GiB <= allocatable_cap 6 GiB with held=4 GiB > 0) -> healthy waiting_resources.
        assert service.inspect(project, line, set(), {"runs": []}, resources_state)["state"] == "waiting_resources"

        # 2. External memory drop makes allocatable_cap 4 GiB (< 5 GiB requested) -> stalled, NOT waiting_resources.
        resources_state["capacity"]["memory_available_bytes"] = 0
        resources_state["capacity"]["allocatable_memory_bytes"] = 4 * GIB
        obs = service.inspect(project, line, set(), {"runs": []}, resources_state)
        assert obs["state"] == "stalled"
        assert obs["reason"] == "external_memory_starvation"
        assert obs["allocations"] == ["alloc-wait"]

        # 3. No peer runs (held_memory_bytes = 0) -> also cannot wait for peers -> stalled.
        resources_state["capacity"]["held_memory_bytes"] = 0
        resources_state["capacity"]["allocatable_memory_bytes"] = 8 * GIB
        assert service.inspect(project, line, set(), {"runs": []}, resources_state)["state"] == "stalled"

        # 4. External memory pressure annotation via poll() triggers Watchdog diagnosis instead of suppressing it.
        resources_state["capacity"]["held_memory_bytes"] = 4 * GIB
        resources_state["capacity"]["allocatable_memory_bytes"] = 4 * GIB
        await service.poll()
        assert calls == []
        clock[0] += timedelta(minutes=10)
        await service.poll()
        await asyncio.gather(*service.active.values()) if service.active else None
        assert len(calls) == 1
        assert calls[0]["context"]["location"]["reason"] == "external_memory_starvation"
    finally:
        await service.close()
        control.close()


@pytest.mark.asyncio
async def test_resource_service_and_watchdog_integration_on_external_memory_drop(tmp_path, monkeypatch):
    monkeypatch.delenv("AUTORESEARCH_OS_MEMORY_RESERVE_BYTES", raising=False)
    store = Store(tmp_path)
    physical = {"cpu_cores": 4, "memory_total_bytes": 16 * GIB, "memory_available_bytes": 8 * GIB, "gpus": []}
    monkeypatch.setattr("backend.runtime.runner_resources.detect_resources", lambda *_: dict(physical))

    p_peer, s_peer = _make_project_and_spec(store, "peer-wd")
    p_wait, s_wait = _make_project_and_spec(store, "wait-wd")
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(p_peer["id"], p_peer["deadline_at"])
    control.register_project(p_wait["id"], p_wait["deadline_at"])
    store.update_line(p_wait["id"], "line-01", active_spec_id=s_wait.spec_id, cycle_id="cycle-1", direction_epoch=1)

    rs = ResourceService(store.path, control, dict(physical))
    assert rs.request_allocation(_request_payload(p_peer, s_peer, "peer-req", 4 * GIB))["state"] == "granted"
    physical["memory_available_bytes"] = 4 * GIB
    queued = rs.request_allocation(_request_payload(p_wait, s_wait, "wait-req", 6 * GIB))
    assert queued["state"] == "queued"

    clock = [datetime.now(timezone.utc)]
    calls = []

    class Adapter:
        async def execute_turn(self, **kwargs):
            calls.append(kwargs)
            return {"content_markdown": "外部进程占用内存导致无法满足。", "actions": []}

    runner = SimpleNamespace(status=lambda: {"runs": []}, resources=rs.resources)
    engine = SimpleNamespace(store=store, control=control, runner=runner, demo=Adapter(), live=Adapter())
    wd = WatchdogService(engine, clock=lambda: clock[0])
    try:
        # Initially peer-wait is healthy; polling p_wait should not diagnose it.
        await wd.poll()
        clock[0] += timedelta(minutes=10)
        await wd.poll()
        assert not calls

        # External process consumes 3 GiB while p_wait is queued -> allocatable_cap drops to 5 GiB < 6 GiB.
        physical["memory_available_bytes"] = 1 * GIB
        clock[0] += timedelta(minutes=10)
        await wd.poll()
        await asyncio.gather(*wd.active.values()) if wd.active else None
        wait_calls = [c for c in calls if c["research_id"] == p_wait["id"]]
        assert len(wait_calls) == 1
        assert wait_calls[0]["context"]["location"]["reason"] == "external_memory_starvation"
    finally:
        await wd.close()
        control.close()
