"""Focused unit tests verifying legacy v1 isolation on pure v2 paths."""
from __future__ import annotations

import asyncio
import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from langgraph.checkpoint.memory import MemorySaver

import apps.api.arbitration_views as arbitration_views
from apps.api.main import create_app
from backend.adapters.dsh import RuntimeBlocked
from backend.graphs.engine import ResearchEngine
from backend.graphs.legacy_v1 import (
    clean_context,
    has_legacy_v1_activity,
    has_legacy_v1_arbitrations,
    revision_roles,
)
from backend.persistence.store import Store
from backend.runtime.control import ControlSupervisor
from packages.contracts.research import MessageReply


def _repo_root() -> str:
    return str(Path(__file__).resolve().parents[2])


def test_pure_v2_imports_do_not_load_legacy_v1_modules():
    """Fresh Python process importing v2 engine/discussion/views must not import v1 modules."""
    script = (
        "import json, sys\n"
        "from backend.graphs.engine import ResearchEngine\n"
        "from backend.graphs.discussion_v2 import MemberDiscussion\n"
        "from apps.api.arbitration_views import request_list\n"
        "from backend.runtime.worker import run_worker\n"
        "forbidden = [\n"
        "    'backend.graphs.arbitration',\n"
        "    'backend.graphs.decomposition',\n"
        "    'backend.graphs.dependencies',\n"
        "    'backend.graphs.recovery_schema',\n"
        "]\n"
        "loaded = [m for m in forbidden if m in sys.modules]\n"
        "print(json.dumps(loaded))\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script],
        cwd=_repo_root(),
        capture_output=True,
        text=True,
        check=True,
    )
    assert json.loads(proc.stdout.strip()) == []


def test_research_engine_lazy_v1_bridge_preserves_access_and_setters(tmp_path, monkeypatch):
    import backend.graphs.arbitration as arb_mod
    import backend.graphs.decomposition as decomp_mod
    import backend.graphs.dependencies as dep_mod

    store = Store(tmp_path)
    control = ControlSupervisor(tmp_path / "control")
    instantiated = []

    orig_arb = arb_mod.ArbitrationService
    orig_dep = dep_mod.DependencyService
    orig_decomp = decomp_mod.DecompositionService

    class TrackedArb(orig_arb):
        def __init__(self, engine):
            instantiated.append("arbitration")
            super().__init__(engine)

    class TrackedDep(orig_dep):
        def __init__(self, engine):
            instantiated.append("dependencies")
            super().__init__(engine)

    class TrackedDecomp(orig_decomp):
        def __init__(self, engine):
            instantiated.append("decompositions")
            super().__init__(engine)

    monkeypatch.setattr(arb_mod, "ArbitrationService", TrackedArb)
    monkeypatch.setattr(dep_mod, "DependencyService", TrackedDep)
    monkeypatch.setattr(decomp_mod, "DecompositionService", TrackedDecomp)

    try:
        engine = ResearchEngine(store, control, None, None, MemorySaver())
        assert instantiated == []
        assert engine._legacy_v1._arbitration is None
        assert engine._legacy_v1._dependencies is None
        assert engine._legacy_v1._decompositions is None

        # Accessing lazily instantiates once and caches the instance.
        arb = engine.arbitration
        assert isinstance(arb, TrackedArb)
        assert engine.arbitration is arb
        assert instantiated == ["arbitration"]

        dep = engine.dependencies
        assert isinstance(dep, TrackedDep)
        assert engine.dependencies is dep
        assert instantiated == ["arbitration", "dependencies"]

        decomp = engine.decompositions
        assert isinstance(decomp, TrackedDecomp)
        assert engine.decompositions is decomp
        assert instantiated == ["arbitration", "dependencies", "decompositions"]

        # Monkeypatching / assigning via setter works cleanly.
        custom_arb = SimpleNamespace(tag="custom-arb")
        custom_dep = SimpleNamespace(tag="custom-dep")
        custom_decomp = SimpleNamespace(tag="custom-decomp")
        engine.arbitration = custom_arb
        engine.dependencies = custom_dep
        engine.decompositions = custom_decomp
        assert engine.arbitration is custom_arb
        assert engine.dependencies is custom_dep
        assert engine.decompositions is custom_decomp

        # Assigning on ResearchEngine.__new__ (skipping __init__) also works cleanly.
        bare = ResearchEngine.__new__(ResearchEngine)
        bare.store = store
        bare.arbitration = custom_arb
        assert bare.arbitration is custom_arb
        assert instantiated == ["arbitration", "dependencies", "decompositions"]

        # Deleter resets back to lazy construction.
        del engine.arbitration
        assert isinstance(engine.arbitration, TrackedArb)
        assert instantiated == ["arbitration", "dependencies", "decompositions", "arbitration"]
    finally:
        control.close()


def test_clean_context_and_revision_roles_reexported_and_decoupled_from_arbitration():
    import backend.graphs.arbitration as arb_mod

    assert arb_mod.clean_context is clean_context
    assert arb_mod.revision_roles is revision_roles
    cleaned = clean_context({"api_key": "secret", "topic": "x", "nested": [{"secret_token": 1, "ok": 2}]})
    assert cleaned == {"topic": "x", "nested": [{"ok": 2}]}
    roles = revision_roles(
        {"scope_kind": "discussion", "line_id": "line-01", "reason_code": "design_deadlock"},
        {"role": "critic", "revision_routes": {"exploration": "revise_exploration"}, "task": {"exploration": {"content_markdown": "plan"}}},
    )
    assert roles == ["critic", "exploration"]


@pytest.mark.asyncio
async def test_member_discussion_god_finalization_does_not_import_arbitration(tmp_path):
    script = (
        "import asyncio, json, sys\n"
        "from pathlib import Path\n"
        "from backend.graphs.discussion_v2 import MemberDiscussion\n"
        "from backend.persistence.store import Store\n"
        "store = Store(Path(sys.argv[1]))\n"
        "p = store.start_project(store.create_project({'client_request_id': 'v2-god', 'topic': 't', 'mode': 'demo'})['id'])\n"
        "class FakeEngine:\n"
        "    def __init__(self, s): self.store = s\n"
        "    async def guard(self, rid): return self.store.project(rid)\n"
        "    def validate_discussion_output(self, role, output, context, next_step=None): pass\n"
        "    async def turn(self, rid, member, role, did, turn_id, schema, context, **opts):\n"
        "        name = schema.__name__\n"
        "        if name == 'DiscussionTurn':\n"
        "            return {'content_markdown': 'ok', 'end_vote': {'final_output': {'content_markdown': 'ok'}}}\n"
        "        if name == 'EndBallot':\n"
        "            return {'approve': False, 'next_step': 'implementation'}\n"
        "        return {'next_step': 'implementation', 'final_output': {'content_markdown': 'god final'}}\n"
        "res = asyncio.run(MemberDiscussion(FakeEngine(store)).run(p['id'], 'd:group-v3', 'critic', ['A', 'B'], {'topic': 't', 'api_key': 'hide'}, 'line-01', ['A', 'B']))\n"
        "print(json.dumps({'decision_source': res['decision_source'], 'arb_imported': 'backend.graphs.arbitration' in sys.modules}))\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path)],
        cwd=_repo_root(),
        capture_output=True,
        text=True,
        check=True,
    )
    result = json.loads(proc.stdout.strip())
    assert result == {"decision_source": "god", "arb_imported": False}


def test_has_legacy_v1_activity_predicates(tmp_path):
    store = Store(tmp_path)
    v2 = store.start_project(store.create_project({"topic": "v2", "mode": "demo", "client_request_id": "v2"})["id"])
    other = store.start_project(store.create_project({"topic": "other", "mode": "demo", "client_request_id": "other"})["id"])

    # Pure v2 project with normal tasks and even a non-arbitrable v2 task failure stays False.
    v2_task = store.add_task(v2["id"], "line", {"line_id": "line-01", "discussion_protocol": 2}, "v2-line")
    store.finish_task(v2_task["id"], error={"code": "dsh_runtime_error", "message": "transient"})
    assert has_legacy_v1_activity(store) is False
    assert has_legacy_v1_activity(store, v2["id"]) is False
    assert has_legacy_v1_activity(store, v2["id"], include_failed_tasks=True) is False
    assert has_legacy_v1_arbitrations(store, v2["id"]) is False

    # Arbitrable failed task triggers only when include_failed_tasks=True.
    arb_fail = store.add_task(v2["id"], "boss", {}, "arb-fail")
    store.finish_task(arb_fail["id"], error={"code": "decision_blocked", "message": "legacy"})
    assert has_legacy_v1_activity(store, v2["id"]) is False
    assert has_legacy_v1_activity(store, v2["id"], include_failed_tasks=True) is True
    assert has_legacy_v1_activity(store, other["id"], include_failed_tasks=True) is False

    # Explicit v1 task payload triggers immediately.
    store.add_task(other["id"], "boss", {"discussion_protocol": 1}, "v1-boss")
    assert has_legacy_v1_activity(store, other["id"]) is True

    # Persisted v1 record kinds trigger scoped to their project.
    v1_proj = store.create_project({"topic": "v1", "mode": "demo", "client_request_id": "v1"})["id"]
    store.put("dependency_block", "dep-1", {"status": "waiting"}, v1_proj)
    assert has_legacy_v1_activity(store, v1_proj) is True
    assert has_legacy_v1_arbitrations(store, v1_proj) is True


@pytest.mark.asyncio
async def test_worker_skips_v1_polling_for_pure_v2_and_runs_for_v1(tmp_path, monkeypatch):
    import backend.graphs.engine as engine_module
    import backend.runtime.control as control_module
    import backend.runtime.runner as runner_module
    import backend.runtime.worker as worker_module

    store = Store(tmp_path)
    p = store.start_project(store.create_project({"topic": "v2 worker", "client_request_id": "v2-worker", "mode": "demo"})["id"])
    for initial in store.pending_tasks():
        store.finish_task(initial["id"], result={})
    task = store.add_task(p["id"], "paper", {}, "v2-paper-task")
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(p["id"], p["deadline_at"])

    created_engines = []
    v1_calls = []
    paper_calls = []

    class PureV2Engine(ResearchEngine):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            created_engines.append(self)

        async def paper(self, t):
            paper_calls.append(t["id"])
            # Trigger a retryable failure once so deferred_retries runs, then succeed.
            if len(paper_calls) == 1:
                raise control_module.ControlUnavailable("transient control retry")
            return await self.turn(p["id"], "paper", "paper", t["id"], "reply", MessageReply, {"no_arbitration": True})

    async def forbidden_lease_recovery(*args, **kwargs):
        v1_calls.append("recover_arbitration_leases")

    async def forbidden_migration(*args, **kwargs):
        v1_calls.append("migrate_arbitrable_tasks")
        return []

    monkeypatch.setattr(worker_module, "recover_arbitration_leases", forbidden_lease_recovery)
    monkeypatch.setattr(worker_module, "migrate_arbitrable_tasks", forbidden_migration)
    monkeypatch.setattr(engine_module, "ResearchEngine", PureV2Engine)
    monkeypatch.setattr(control_module, "ControlClient", lambda _: control)
    monkeypatch.setattr(runner_module, "RunnerClient", lambda _: None)
    monkeypatch.setenv("AUTORESEARCH_WORKER_CONCURRENCY", "1")

    worker = asyncio.create_task(worker_module.run_worker(tmp_path, "fixture", "fixture"))
    try:
        async with asyncio.timeout(12):
            while True:
                saved = store.get("task", task["id"])
                assert saved["status"] != "failed", saved.get("error")
                if saved["status"] == "completed":
                    break
                if worker.done():
                    await worker
                await asyncio.sleep(0.05)
        # Let at least one more idle 0.4s hot-loop tick run after completion.
        await asyncio.sleep(0.5)
        assert v1_calls == []
        assert len(created_engines) == 1
        engine = created_engines[0]
        assert engine._legacy_v1._arbitration is None
        assert engine._legacy_v1._dependencies is None
        assert engine._legacy_v1._decompositions is None
    finally:
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)
        control.close()


@pytest.mark.asyncio
async def test_worker_executes_v1_recovery_when_legacy_records_exist(tmp_path, monkeypatch):
    import backend.graphs.engine as engine_module
    import backend.runtime.control as control_module
    import backend.runtime.runner as runner_module
    import backend.runtime.worker as worker_module

    store = Store(tmp_path)
    p = store.start_project(store.create_project({"topic": "v1 worker", "client_request_id": "v1-worker", "mode": "demo"})["id"])
    for initial in store.pending_tasks():
        store.finish_task(initial["id"], result={})

    from langgraph.types import interrupt

    parent = store.add_task(p["id"], "paper", {}, "v1-parent")

    control = ControlSupervisor(tmp_path / "control")
    control.register_project(p["id"], p["deadline_at"])
    seen_wake = []

    class V1AwareEngine(ResearchEngine):
        async def paper(self, t):
            outcome = interrupt({"resume_token": "tok-1"})
            seen_wake.append(outcome)
            return {"title": "resumed", "content_markdown": "done"}

    monkeypatch.setattr(engine_module, "ResearchEngine", V1AwareEngine)
    monkeypatch.setattr(control_module, "ControlClient", lambda _: control)
    monkeypatch.setattr(runner_module, "RunnerClient", lambda _: None)
    monkeypatch.setenv("AUTORESEARCH_WORKER_CONCURRENCY", "1")

    worker = asyncio.create_task(worker_module.run_worker(tmp_path, "fixture", "fixture"))
    try:
        async with asyncio.timeout(12):
            while True:
                saved = store.get("task", parent["id"])
                assert saved["status"] != "failed", saved.get("error")
                if saved["status"] == "waiting_recovery":
                    break
                if worker.done():
                    await worker
                await asyncio.sleep(0.05)
            store.put(
                "decomposition_plan",
                "arb-1:plan",
                {
                    "root_task_id": parent["id"],
                    "resume_token": "tok-1",
                    "status": "fulfilled",
                    "result": {"title": "ok", "content_markdown": "ok", "evidence_ids": []},
                    "arbitration_id": "arb-1",
                    "recovery_chain_id": "chain-1",
                },
                p["id"],
            )
            while True:
                saved = store.get("task", parent["id"])
                assert saved["status"] != "failed", saved.get("error")
                if saved["status"] == "completed":
                    break
                if worker.done():
                    await worker
                await asyncio.sleep(0.05)
        assert seen_wake and seen_wake[0]["resume_token"] == "tok-1"
        assert store.get("recovery_resume_outbox", f"{parent['id']}:tok-1")["status"] == "delivered"
    finally:
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)
        control.close()


def test_arbitration_views_fast_paths_pure_v2_and_projects_v1_history(tmp_path, monkeypatch):
    app = create_app(tmp_path, control_client=object(), testing=True)
    client = TestClient(app)
    token = client.get("/api/session").json()["csrf_token"]
    client.headers["X-CSRF-Token"] = token
    project = client.post(
        "/api/research",
        json={"title": "v2 fastpath", "topic": "test", "mode": "demo", "client_request_id": "fastpath"},
    ).json()
    rid = project["id"]
    store = app.state.store

    # Populate typical v2 records.
    store.put("spec", "spec-1", {"spec_id": "spec-1", "version": 1, "discussion_protocol": 2}, rid)
    store.put("submission", "sub-1", {"line_id": "line-01", "status": "awaiting_verification"}, rid)
    store.emit(rid, "discussion.finalized", {"discussion_id": "d-1"})

    calls = []
    orig_events = arbitration_views.arbitration_events
    orig_list = store.list

    def tracked_events(*args, **kwargs):
        calls.append("arbitration_events")
        return orig_events(*args, **kwargs)

    def tracked_list(kind, *args, **kwargs):
        calls.append(("list", kind))
        return orig_list(kind, *args, **kwargs)

    monkeypatch.setattr(arbitration_views, "arbitration_events", tracked_events)
    monkeypatch.setattr(store, "list", tracked_list)

    assert arbitration_views.request_list(store, rid) == []
    assert calls == []

    snap = client.get(f"/api/research/{rid}/snapshot")
    assert snap.status_code == 200
    assert snap.json()["arbitrations"] == []
    assert "arbitration_events" not in calls
    assert not any(
        isinstance(entry, tuple) and entry[0] == "list" and entry[1] not in {"watchdog_event", "watchdog_action"}
        for entry in calls
    )

    calls.clear()
    arb_list = client.get(f"/api/research/{rid}/arbitrations")
    assert arb_list.status_code == 200
    assert arb_list.json() == {"items": [], "next_cursor": None}
    assert calls == []

    # Even if a dependency_block exists without arbitration_request, arbitration_events is not scanned.
    store.put("dependency_block", "dep-only", {"status": "waiting"}, rid)
    assert arbitration_views.request_list(store, rid) == []
    assert "arbitration_events" not in calls

    # Adding a historical arbitration_request restores full read-only projection.
    calls.clear()
    aid = "arb-v1"
    store.put(
        "arbitration_request",
        aid,
        {
            "arbitration_id": aid,
            "scope_kind": "discussion",
            "scope_id": "boss",
            "reason_code": "decision_blocked",
            "snapshot_id": aid + ":snapshot",
            "snapshot_hash": "hash",
            "source_task_id": "boss-task",
            "status": "applied",
            "created_at": "2026-10-29T00:00:00Z",
            "decision_id": aid + ":decision",
            "decision_hash": "dhash",
            "effect_id": aid + ":effect",
        },
        rid,
    )
    store.put(
        "arbitration_decision",
        aid + ":decision",
        {"arbitration_id": aid, "decision_hash": "dhash", "decision": {"action": "select_candidate"}},
        rid,
    )
    store.emit(rid, "arbitration.requested", {"arbitration_id": aid})
    store.emit(rid, "arbitration.decided", {"arbitration_id": aid, "decision_id": aid + ":decision", "decision_hash": "dhash"})
    store.emit(rid, "arbitration.applied", {"arbitration_id": aid, "effect_id": aid + ":effect", "decision_hash": "dhash"})

    views = arbitration_views.request_list(store, rid)
    assert len(views) == 1
    assert views[0]["arbitration_id"] == aid
    assert views[0]["status"] == "applied"
    assert views[0]["applied_action"] == "select_candidate"
    assert "arbitration_events" in calls


def test_worker_pure_v2_subprocess_never_imports_v1_even_on_runtime_blocked(tmp_path):
    """Running run_worker on a pure v2 project never imports v1 modules even across idle ticks and RuntimeBlocked."""
    script = (
        "import asyncio, json, sys\n"
        "from pathlib import Path\n"
        "from backend.adapters.dsh import RuntimeBlocked\n"
        "from backend.graphs.engine import ResearchEngine\n"
        "from backend.persistence.store import Store\n"
        "from backend.runtime.control import ControlSupervisor\n"
        "import backend.graphs.engine as engine_mod\n"
        "import backend.runtime.control as control_mod\n"
        "import backend.runtime.runner as runner_mod\n"
        "import backend.runtime.worker as worker_mod\n"
        "root = Path(sys.argv[1])\n"
        "store = Store(root)\n"
        "p = store.start_project(store.create_project({'topic': 'sub', 'client_request_id': 'sub', 'mode': 'demo'})['id'])\n"
        "for t in store.pending_tasks(): store.finish_task(t['id'], result={})\n"
        "task = store.add_task(p['id'], 'paper', {}, 'v2-blocked')\n"
        "control = ControlSupervisor(root / 'control')\n"
        "control.register_project(p['id'], p['deadline_at'])\n"
        "class SubEngine(ResearchEngine):\n"
        "    async def paper(self, t):\n"
        "        raise RuntimeBlocked('line_finished', 'done')\n"
        "engine_mod.ResearchEngine = SubEngine\n"
        "control_mod.ControlClient = lambda _: control\n"
        "runner_mod.RunnerClient = lambda _: None\n"
        "async def run():\n"
        "    w = asyncio.create_task(worker_mod.run_worker(root, 'x', 'x'))\n"
        "    try:\n"
        "        while store.get('task', task['id'])['status'] != 'completed':\n"
        "            await asyncio.sleep(0.05)\n"
        "        await asyncio.sleep(0.5)\n"
        "    finally:\n"
        "        w.cancel()\n"
        "        await asyncio.gather(w, return_exceptions=True)\n"
        "        control.close()\n"
        "asyncio.run(run())\n"
        "v1_mods = [m for m in ('backend.graphs.arbitration','backend.graphs.decomposition','backend.graphs.dependencies','backend.graphs.recovery_schema') if m in sys.modules]\n"
        "print(json.dumps(v1_mods))\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path)],
        cwd=_repo_root(),
        capture_output=True,
        text=True,
        check=True,
    )
    assert json.loads(proc.stdout.strip()) == []


@pytest.mark.asyncio
async def test_worker_handles_arbitration_required_when_raised(tmp_path, monkeypatch):
    import backend.graphs.engine as engine_module
    import backend.runtime.control as control_module
    import backend.runtime.runner as runner_module
    import backend.runtime.worker as worker_module
    from backend.graphs.arbitration import ArbitrationRequired

    store = Store(tmp_path)
    p = store.start_project(store.create_project({"topic": "arb req", "client_request_id": "arb-req", "mode": "demo"})["id"])
    for initial in store.pending_tasks():
        store.finish_task(initial["id"], result={})
    task = store.add_task(p["id"], "paper", {}, "arb-req-task")
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(p["id"], p["deadline_at"])
    recovered_calls = []

    class ArbEngine(ResearchEngine):
        async def paper(self, t):
            if not recovered_calls:
                raise ArbitrationRequired(
                    "invalid_output",
                    "needs god",
                    resume_point="engine.validate_output",
                    context={"instruction": "fix"},
                )
            return {"title": "fixed", "content_markdown": "ok"}

        async def recover_required_task(self, t, error):
            recovered_calls.append(error.recovery["resume_point"])
            store.patch("task", t["id"], status="pending", owner=None)
            return True

    monkeypatch.setattr(engine_module, "ResearchEngine", ArbEngine)
    monkeypatch.setattr(control_module, "ControlClient", lambda _: control)
    monkeypatch.setattr(runner_module, "RunnerClient", lambda _: None)
    monkeypatch.setenv("AUTORESEARCH_WORKER_CONCURRENCY", "1")

    worker = asyncio.create_task(worker_module.run_worker(tmp_path, "fixture", "fixture"))
    try:
        async with asyncio.timeout(12):
            while True:
                saved = store.get("task", task["id"])
                assert saved["status"] != "failed", saved.get("error")
                if saved["status"] == "completed":
                    break
                if worker.done():
                    await worker
                await asyncio.sleep(0.05)
        assert recovered_calls == ["engine.validate_output"]
    finally:
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)
        control.close()

