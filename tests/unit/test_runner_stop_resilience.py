import concurrent.futures
import inspect
import json
import sqlite3
import sys
import time
from pathlib import Path

from fastapi.routing import APIRoute

from backend.persistence.store import Store
from backend.runtime.control import ControlSupervisor
from backend.runtime.processes import identity_alive
from backend.runtime.runner import RunnerSupervisor
from backend.runtime.runner_http import create_app
from packages.contracts.research import ExperimentSpec, digest


def eventually(predicate, timeout=8.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        value = predicate()
        if value:
            return value
        time.sleep(0.03)
    result = predicate()
    assert result
    return result


def _make_runner_env(tmp_path: Path):
    store = Store(tmp_path)
    project = store.start_project(
        store.create_project(
            {
                "client_request_id": "stop-resilience",
                "topic": "Stop resilience under SQLite lock",
                "mode": "demo",
                "max_runtime_seconds": 120,
            }
        )["research_id"]
    )
    rid = project["research_id"]
    store.put("agent", f"{rid}:line-01/implementation", {"role": "implementation"}, rid)
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(rid, project["deadline_at"])
    spec = ExperimentSpec(
        spec_id="spec-resilience",
        version=1,
        question="Stop resilience",
        hypothesis="Deterministic",
        fixed={"steps": 1},
        baseline="none",
        data={"source": "synthetic"},
        metrics=["elapsed"],
        design={"method": "sleep"},
        monitoring={"signal": "stdout"},
        completion_criteria="exits",
        deadline_at=project["deadline_at"],
    )
    spec_payload = {**spec.model_dump(), "spec_hash": digest(spec.model_dump()), "line_id": "line-01"}
    store.put("spec", spec.spec_id, spec_payload, rid)
    runner = RunnerSupervisor(
        tmp_path,
        control,
        capacity={
            "cpu_cores": 4,
            "memory_total_bytes": 2 * 1024**3,
            "memory_available_bytes": 2 * 1024**3,
            "gpus": [],
        },
    )
    request = {
        "research_id": rid,
        "implementation_agent_id": "line-01/implementation",
        "line_id": "line-01",
        "spec_id": spec.spec_id,
        "spec_version": 1,
        "spec_hash": spec_payload["spec_hash"],
        "cpu_cores": 1,
        "memory_bytes": 268435456,
        "control_generation": 1,
        "resource_request_id": "req-resilience-1",
        "gpu_count": 0,
    }
    return store, project, control, runner, request


def test_stop_project_kills_formal_and_light_cpu_under_sqlite_write_lock_and_reconciles(tmp_path):
    store, project, control, runner, request = _make_runner_env(tmp_path)
    rid = project["research_id"]
    lock_conn = None
    try:
        allocation = runner.request_allocation(request)
        run = runner.start(
            {
                **allocation,
                "experiment_run_id": "run-locked-stop",
                "start_operation_id": "start-locked-stop",
                "code_version": "code-v1",
                "cwd": str(tmp_path),
                "command": [sys.executable, "-c", "import time\nwhile True:\n    time.sleep(0.1)"],
            }
        )
        formal_pid = run["pid"]
        formal_create_time = run["process_create_time"]
        assert identity_alive(formal_pid, formal_create_time)

        light_payload = {
            "research_id": rid,
            "agent_id": "line-01/implementation",
            "role": "implementation",
            "line_id": "line-01",
            "execution_id": "light-locked-stop",
            "control_generation": 1,
            "code": "import time\nwhile True:\n    time.sleep(0.1)",
        }
        dsh_payload = {
            "research_id": rid,
            "agent_id": "line-01/implementation",
            "role": "implementation",
            "line_id": "line-01",
            "execution_id": "dsh-locked-stop",
            "launch_token": "tok-dsh-locked",
            "control_generation": 1,
            "code": "result = 42",
        }
        runner.light_cpu_operation({**dsh_payload, "operation": "prepare"})
        eventually(lambda: runner.light_cpu.jobs.get("dsh-locked-stop", {}).get("state") == "prepared")
        runner.light_cpu_operation({**dsh_payload, "operation": "claim"})

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            light_future = pool.submit(runner.run_light_cpu, light_payload)
            eventually(lambda: runner.light_cpu.jobs.get("light-locked-stop", {}).get("state") == "running")
            light_job = runner.light_cpu.jobs["light-locked-stop"]
            light_pid = light_job["pid"]
            light_create_time = light_job["process_create_time"]
            assert identity_alive(light_pid, light_create_time)

            # Hold an exclusive SQLite write lock across stop_project().
            lock_conn = sqlite3.connect(store.path, timeout=0.1, isolation_level=None)
            lock_conn.execute("BEGIN EXCLUSIVE")

            result = runner.stop_project(rid, "user_requested")
            assert result["state"] == "terminating"
            assert "run-locked-stop" in result["run_ids"]

            # Processes are killed and cancel.json is written BEFORE the DB lock is released.
            eventually(lambda: not identity_alive(formal_pid, formal_create_time))
            eventually(lambda: not identity_alive(light_pid, light_create_time))
            light_result = light_future.result(timeout=8)
            assert light_result["state"] == "cancelled"

            for eid in ("light-locked-stop", "dsh-locked-stop"):
                cancel_file = Path(runner.light_cpu.jobs[eid]["workspace_dir"]) / "cancel.json"
                assert cancel_file.exists()
                marker = json.loads(cancel_file.read_text(encoding="utf-8"))
                assert marker["reason"] == "user_requested"

            assert runner._deadline_thread.is_alive()
            assert runner._monitor_thread.is_alive()
            assert runner.light_cpu.maintenance.is_alive()

            # Release the exclusive SQLite write lock and verify background reconciliation completes.
            lock_conn.commit()
            lock_conn.close()
            lock_conn = None

        eventually(lambda: runner.status("run-locked-stop")["state"] == "cancelled")
        eventually(lambda: runner.status("run-locked-stop").get("reconciliation_pending") is False)
        eventually(lambda: runner.resources()["allocations"][0]["state"] == "released")
        eventually(
            lambda: next(
                (j for j in runner.service.light_jobs() if j["execution_id"] == "light-locked-stop"), {}
            ).get("state")
            == "cancelled"
        )
        eventually(
            lambda: next(
                (j for j in runner.service.light_jobs() if j["execution_id"] == "light-locked-stop"), {}
            ).get("reconciliation_pending")
            is False
        )
        eventually(
            lambda: next(
                (j for j in runner.service.light_jobs() if j["execution_id"] == "dsh-locked-stop"), {}
            ).get("stop_requested")
            is True
        )
        persisted_light = next(j for j in runner.service.light_jobs() if j["execution_id"] == "light-locked-stop")
        assert "_pending_db_sync" not in persisted_light
    finally:
        if lock_conn is not None:
            try:
                lock_conn.rollback()
            except sqlite3.Error:
                pass
            lock_conn.close()
        runner.close()
        control.close()


def test_stop_project_isolates_light_cpu_failure_and_retries_pending_dispatch(tmp_path, monkeypatch):
    _, project, control, runner, request = _make_runner_env(tmp_path)
    rid = project["research_id"]
    try:
        allocation = runner.request_allocation(request)
        run = runner.start(
            {
                **allocation,
                "experiment_run_id": "run-isolated-stop",
                "start_operation_id": "start-isolated-stop",
                "code_version": "code-v1",
                "cwd": str(tmp_path),
                "command": [sys.executable, "-c", "import time\nwhile True:\n    time.sleep(0.1)"],
            }
        )
        formal_pid = run["pid"]
        formal_create_time = run["process_create_time"]

        attempts = {"count": 0}
        original_light_stop = runner.light_cpu.stop_project

        def flaky_light_stop(research_id, reason="user_requested"):
            attempts["count"] += 1
            if attempts["count"] == 1:
                raise RuntimeError("injected light_cpu failure")
            return original_light_stop(research_id, reason)

        monkeypatch.setattr(runner.light_cpu, "stop_project", flaky_light_stop)
        runner.stop_project(rid, "user_requested")

        # Formal experiment is still stopped even when light_cpu.stop_project failed.
        eventually(lambda: not identity_alive(formal_pid, formal_create_time))
        eventually(lambda: runner.status("run-isolated-stop")["state"] == "cancelled")
        # Pending dispatch was retried by background threads until light_cpu.stop_project succeeded.
        eventually(lambda: attempts["count"] >= 2 and rid in runner._stop_dispatched)
    finally:
        runner.close()
        control.close()


def test_deadlines_monitor_and_light_reconcile_threads_survive_injected_exceptions(tmp_path, monkeypatch):
    _, project, control, runner, request = _make_runner_env(tmp_path)
    rid = project["research_id"]
    try:
        deadline_calls = {"count": 0}
        original_expire_due = runner.light_cpu.expire_due

        def failing_expire_due():
            deadline_calls["count"] += 1
            if deadline_calls["count"] <= 2:
                raise RuntimeError("transient deadline error")
            return original_expire_due()

        monitor_calls = {"count": 0}
        original_connect_control = runner._connect_control

        def failing_connect_control():
            monitor_calls["count"] += 1
            if monitor_calls["count"] <= 2:
                raise RuntimeError("transient monitor error")
            return original_connect_control()

        maintain_calls = {"count": 0}
        original_maintain = runner.light_cpu.dsh.maintain

        def failing_maintain():
            maintain_calls["count"] += 1
            if maintain_calls["count"] <= 2:
                raise RuntimeError("transient maintain error")
            return original_maintain()

        monkeypatch.setattr(runner.light_cpu, "expire_due", failing_expire_due)
        monkeypatch.setattr(runner, "_connect_control", failing_connect_control)
        monkeypatch.setattr(runner.light_cpu.dsh, "maintain", failing_maintain)

        eventually(lambda: deadline_calls["count"] >= 4)
        eventually(lambda: monitor_calls["count"] >= 3)
        eventually(lambda: maintain_calls["count"] >= 3)

        assert runner._deadline_thread.is_alive()
        assert runner._monitor_thread.is_alive()
        assert runner.light_cpu.maintenance.is_alive()

        # Verify deadlines thread still enforces a newly expired run after recovering from errors.
        allocation = runner.request_allocation(request)
        run = runner.start(
            {
                **allocation,
                "experiment_run_id": "run-deadline-after-error",
                "start_operation_id": "start-deadline-after-error",
                "code_version": "code-v1",
                "cwd": str(tmp_path),
                "command": [sys.executable, "-c", "import time\nwhile True:\n    time.sleep(0.1)"],
            }
        )
        with runner._state_lock:
            runner._operations["run-deadline-after-error"]["deadline_at"] = time.time() - 1
        eventually(lambda: not identity_alive(run["pid"], run["process_create_time"]))
        eventually(lambda: runner.status("run-deadline-after-error")["state"] == "cancelled")
        assert rid in runner._stop_dispatched
    finally:
        runner.close()
        control.close()


def test_runner_http_endpoints_are_sync_and_non_blocking_for_event_loop(tmp_path):
    _, project, control, runner, _ = _make_runner_env(tmp_path)
    try:
        app = create_app(tmp_path, supervisor=runner)
        api_routes = [route for route in app.routes if isinstance(route, APIRoute)]
        assert api_routes
        for route in api_routes:
            assert not inspect.iscoroutinefunction(route.endpoint), (
                f"Blocking Runner route {route.path} must be sync def so FastAPI runs it in the threadpool"
            )
    finally:
        runner.close()
        control.close()
