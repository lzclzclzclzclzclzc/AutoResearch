"""Regressions for protocol failures, critic repair routing and configuration echoes."""
import copy
from pathlib import Path

import pytest
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver

from backend.adapters.dsh import ResearchStopped, RuntimeBlocked
from backend.graphs.engine import ResearchEngine
from backend.graphs.tasks import current_task
from backend.persistence.store import Store
from backend.runtime.control import ControlSupervisor
from backend.runtime.recovery import legacy_failure, recover_infrastructure_tasks
from packages.contracts.research import ExperimentSpec, MessageReply, digest


@pytest.fixture
async def scene(tmp_path):
    store = Store(tmp_path)
    project = store.start_project(store.create_project({"client_request_id": "tweets6", "topic": "recovery",
        "mode": "demo", "team": {"n": 1, "m1": 1, "m2": 1, "boss_members": 1},
        "max_runtime_seconds": 120})["id"])
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(project["id"], project["deadline_at"])
    try:
        async with AsyncSqliteSaver.from_conn_string(str(tmp_path / "cp.sqlite")) as saver:
            engine = ResearchEngine(store, control, None, None, saver)
            try:
                yield store, project, engine
            finally:
                await engine.close()
    finally:
        control.close()


def response_error():
    return RuntimeBlocked("model_response_invalid", "stream finish was malformed", provider_error_code="MALFORMED_RESPONSE")


async def test_protocol_failure_retries_same_turn_then_accepts_complete_output(scene):
    store, p, engine = scene
    calls = []
    async def produce(**args):
        calls.append(args["turn_id"])
        if len(calls) < 3:
            raise response_error()
        return {"content_markdown": "complete"}
    engine.demo._produce_turn = produce
    result = await engine.turn(p["id"], "paper", "paper", "task", "reply", MessageReply, {})
    assert result == {"content_markdown": "complete"}
    assert calls == ["reply"] * 3
    retries = [e for e in store.events(p["id"]) if e["type"] == "agent.retry_wait"]
    assert [e["payload"]["attempt"] for e in retries] == [1, 2]
    assert not store.list("arbitration_request", p["id"])


async def test_response_retry_audit_survives_restart_without_an_attempt_limit(scene):
    store, p, engine = scene
    calls = []
    async def produce(**args):
        calls.append(args["turn_id"])
        if len(calls) == 4:
            raise RuntimeError("worker restart")
        if len(calls) <= 5:
            raise response_error()
        return {"content_markdown": "recovered"}
    engine.demo._produce_turn = produce
    with pytest.raises(RuntimeError, match="worker restart"):
        await engine.turn(p["id"], "paper", "paper", "task", "reply", MessageReply, {})
    assert store.list("model_response_retry", p["id"])[0]["failures"] == 3
    assert (await engine.turn(p["id"], "paper", "paper", "task", "reply", MessageReply, {}))["content_markdown"] == "recovered"
    assert calls == ["reply"] * 6
    assert store.list("model_response_retry", p["id"])[0]["failures"] == 4


async def test_stop_after_malformed_response_prevents_replacement(scene):
    store, p, engine = scene
    calls = []
    async def produce(**args):
        calls.append(args["turn_id"])
        engine.control.terminate(p["id"])
        raise response_error()
    engine.demo._produce_turn = produce
    with pytest.raises(ResearchStopped):
        await engine.turn(p["id"], "paper", "paper", "task", "reply", MessageReply, {})
    assert len(calls) == 1 and not store.list("model_response_retry", p["id"])


@pytest.mark.parametrize("always_fail", [False, True])
async def test_god_response_protocol_corrections_pass_three_and_still_obey_stop(scene, always_fail):
    store, p, engine = scene
    calls = []
    async def judge(request, context, attempt, **kwargs):
        calls.append(attempt)
        if always_fail and attempt == 5:
            engine.control.terminate(p["id"])
            raise ResearchStopped("stopped during correction")
        if attempt <= 4:
            raise response_error()
        return {"arbitration_id": request["id"], "snapshot_hash": request["snapshot_hash"],
            "action": "select_candidate", "selected_candidate_id": "member", "content_markdown": "choose", "rationale": "valid"}
    engine.execute_god_turn = judge
    arguments = dict(research_id=p["id"], source_task_id="root", scope_kind="discussion", scope_id="discussion",
        reason_code="decision_blocked", origin_node="discussion.collect", allowed_actions=["select_candidate"],
        context={"role": "boss", "candidates": {"member": {}}, "blockers": []})
    if always_fail:
        with pytest.raises(ResearchStopped):
            await engine.arbitration.resolve(**arguments)
        assert calls == [1, 2, 3, 4, 5]
        assert store.list("arbitration_request", p["id"])[0]["status"] == "cancelled"
    else:
        assert (await engine.arbitration.resolve(**arguments))["action"] == "select_candidate"
        assert calls == [1, 2, 3, 4, 5]


async def test_legacy_protocol_error_is_recovered_only_from_latest_boundary_and_never_after_stop(scene):
    store, p, engine = scene
    task = store.add_task(p["id"], "paper", {}, "legacy")
    store.finish_task(task["id"], error={"code": "model_execution_failed"})
    def boundary(code):
        store.emit(p["id"], "agent.runtime_event", {"notification": {"payload": {"event": {
            "type": "turn/end", "data": {"reason": {"kind": "error", "error": {"code": code}}}}}}}, task_id=task["id"])
    boundary("MALFORMED_RESPONSE")
    assert legacy_failure(store, store.get("task", task["id"]))[0] == "model_response_invalid"
    assert await recover_infrastructure_tasks(store, engine.control) == [task["id"]]
    store.finish_task(task["id"], error={"code": "model_response_invalid"})
    assert not await recover_infrastructure_tasks(store, engine.control)
    store.finish_task(task["id"], error={"code": "model_execution_failed"})
    boundary("AUTH")
    assert legacy_failure(store, store.get("task", task["id"])) is None
    boundary("MALFORMED_RESPONSE")
    engine.control.terminate(p["id"])
    assert not await recover_infrastructure_tasks(store, engine.control)


def line_state(store, p):
    store.put("cycle", "cycle", {"objective": "frozen baseline", "line_id": "line-01"}, p["id"])
    store.update_line(p["id"], "line-01", cycle_id="cycle")
    return dict(research_id=p["id"], line_id="line-01", cycle_id="cycle", task_id="root", direction_epoch=1, revision=1)


async def test_critic_deadlock_routes_to_exploration_then_rechecks_original_issues_before_freezing(scene, monkeypatch):
    store, p, engine = scene
    # Replays the historical pre-unanimity deadlock/revision protocol.
    original_run = engine.discussions.run
    async def legacy_discussion(*args, **kwargs):
        args[4]["discussion_protocol"] = 1
        return await original_run(*args, **kwargs)
    monkeypatch.setattr(engine.discussions, "run", legacy_discussion)
    original, calls = engine.demo._produce_turn, []
    async def produce(**args):
        calls.append((args["role"], args["schema"].__name__, args["context"]))
        if args["schema"].__name__ == "GodDecision":
            request = args["context"]["arbitration_request"]
            assert args["context"]["snapshot"]["revision_routes"] == {"exploration": "revise_exploration"}
            assert '"revision_target_roles": ["critic", "exploration"]' in args["prompt"]
            return {"arbitration_id": request["id"], "snapshot_hash": request["snapshot_hash"], "action": "request_revision",
                "target_role": "exploration", "instructions": "correct the candidate", "allowed_changes": ["method"],
                "acceptance_checks": ["critic must resolve original issue"], "content_markdown": "revise upstream", "rationale": "code defect"}
        output = await original(**args)
        if args["role"] == "exploration" and args["schema"].__name__ == "Proposal":
            output["candidate"] = {"method": "fixed" if args["context"].get("god_revision") else "broken"}
        if args["role"] == "critic" and args["schema"].__name__ == "Review":
            fixed = args["context"]["exploration"]["selected_payload"]["method"] == "fixed"
            output.update(ready_for_vote=fixed, new_evidence=[], issues=[{"issue_id": "cmf-004", "category": "must_fix",
                "description": "result file is not written", "resolved": fixed, "resolution": "candidate now writes it" if fixed else ""}])
        if args["schema"] is ExperimentSpec:
            assert args["context"]["exploration"]["selected_payload"] == {"method": "fixed"}
        return output
    engine.demo._produce_turn = produce
    result = await engine.design(line_state(store, p))
    assert result["spec_id"] and len(store.list("spec", p["id"])) == 1
    requests = store.list("arbitration_request", p["id"])
    assert len(requests) == 1 and requests[0]["status"] == "applied"
    discussion = next(d for d in store.list("discussion", p["id"])
        if d["members"] == engine.members(p, "critic", "line-01"))
    reviews = [r for k, r in discussion["records"].items() if k.startswith("review:")]
    assert any(not r["issues"][0]["resolved"] for r in reviews) and any(r["issues"][0]["resolved"] for r in reviews)
    assert len([c for c in calls if c[0] == "exploration" and c[1] == "Proposal"]) == 3


async def test_implementation_uses_frozen_plan_without_configuration_echo_repair(scene):
    store, p, engine = scene
    state = line_state(store, p)
    spec = ExperimentSpec(spec_id="spec", version=1, question="q", hypothesis="h", fixed={"seed": 42, "methods": "word"},
        baseline="b", data={}, metrics=["f1"], design={}, monitoring={}, completion_criteria="done", deadline_at=p["deadline_at"])
    store.put("spec", "spec", spec.model_dump(), p["id"])
    state["spec_id"] = "spec"
    original, calls = engine.demo._produce_turn, []
    async def produce(**args):
        calls.append(args["turn_id"])
        assert args["context"]["spec"]["fixed"] == spec.fixed
        output = await original(**args)
        # Old clients may still send a declaration. It is neither runtime evidence
        # nor a reason to reopen design; the immutable plan remains authoritative.
        output["actual_config"] = {**copy.deepcopy(spec.fixed), "methods": "char", "data": {}}
        return output
    engine.demo._produce_turn = produce
    result = await engine.implement(state)
    assert calls == ["code"]
    assert result["implementation_route"] == "organize"
    implementation = store.list("implementation", p["id"])[0]
    assert implementation["files"] and implementation["spec_id"] == "spec"
    assert "actual_config" not in implementation
    assert store.get("spec", "spec")["fixed"] == {"seed": 42, "methods": "word"}
    assert not store.list("implementation_config_repair", p["id"])
    assert not store.list("spec_revision_request", p["id"])


@pytest.mark.parametrize("persisted", [False, True])
@pytest.mark.parametrize("correction_turn", ["code:config-repair", "code:config-repair:repair",
    "code:config-repair:repair-2", "code:config-repair:more-output:131072:2"])
async def test_implementation_replay_preserves_completed_legacy_source_correction(scene, persisted, correction_turn):
    store, project, engine = scene
    state = line_state(store, project)
    plan = ExperimentSpec(spec_id="spec", version=1, question="q", hypothesis="h", fixed={"seed": 42},
        baseline="b", data={}, metrics=["f1"], design={}, monitoring={}, completion_criteria="done",
        deadline_at=project["deadline_at"])
    store.put("spec", "spec", plan.model_dump(), project["id"])
    state["spec_id"] = "spec"
    implementation_id = "spec:implementation-1"
    agent_id = "line-01/implementation"
    original = {"files": {"main.py": "print('original')"}, "entrypoint": "main.py"}
    corrected = {**original, "files": {"main.py": "print('corrected')"}, "actual_config": {"seed": 42}}
    store.put("implementation_config_repair", implementation_id + ":config-repair",
        {"spec_id": "spec", "status": "corrected", "original_output": original}, project["id"])
    for turn_id, output in [("code", original), (correction_turn, corrected)]:
        key = "demo-" + digest([project["id"], agent_id, implementation_id, turn_id])
        store.put("execution", key, {"agent_id": agent_id, "task_id": implementation_id,
            "turn_id": turn_id, "status": "completed", "output": output}, project["id"])
    if persisted:
        workspace = store.data_dir / "legacy-source"
        workspace.mkdir()
        (workspace / "main.py").write_text(corrected["files"]["main.py"], encoding="utf-8")
        store.put("implementation", implementation_id, {**corrected, "cwd": str(workspace)}, project["id"])
    result = await engine.implement(state)
    assert result["implementation_route"] == "organize"
    saved = store.get("implementation", implementation_id)
    assert saved["files"] == {"main.py": "print('corrected')"}
    assert (Path(saved["cwd"]) / "main.py").read_text(encoding="utf-8") == "print('corrected')"
    assert len(store.list("execution", project["id"])) == 2
