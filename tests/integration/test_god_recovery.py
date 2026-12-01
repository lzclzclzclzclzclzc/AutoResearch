import asyncio
from datetime import datetime, timedelta, timezone

import pytest
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver

from backend.adapters.dsh import RuntimeBlocked
from backend.graphs.engine import ResearchEngine, god_prompt_context
from backend.graphs.tasks import PaperGraph, TaskSuspended, current_task
from backend.graphs.decomposition import merge_parts, fragment_contract
from backend.persistence.store import Store
from backend.runtime.control import ControlSupervisor
from packages.contracts.research import MessageReply, ExperimentSpec, Implementation, BossDecision, GodDecision, digest


def split_plan(schema=MessageReply):
    return {"target_schema_hash": digest(schema.model_json_schema()), "parts": [
        {"part_id": name, "instructions": "write " + name,
         "output_schema": {"type": "object", "properties": {"sections": {"type": "object", "properties": {name: {"type": "string"}},
             "required": [name], "additionalProperties": False}}, "required": ["sections"], "additionalProperties": False},
         "allowed_write_paths": ["/sections/" + name], "depends_on": []} for name in ("first", "second")],
        "merge_plan": {"strategy": "markdown_sections", "order": ["first", "second"], "base_output": {}},
        "invariants": {}}


async def recover_truncated_parent(engine, research_id, task_id, instruction):
    # Start at the recovery entry for an already recorded failure. Correction
    # attempts stay unlimited and are exercised separately by test_output_limits.
    async with asyncio.timeout(10):
        return await engine.arbitration.repair_turn(research_id, "boss/member-01", "boss",
            task_id, "reply", MessageReply, {"instruction": instruction},
            reason_code="model_output_truncated", diagnostic={"code": "model_output_truncated",
                "message": "Recorded incomplete parent response requires decomposition"})


@pytest.mark.asyncio
@pytest.mark.parametrize("legacy, already_applied", [(False, False), (True, False), (True, True)])
async def test_revision_handoff_resumes_minimal_and_saved_legacy_constraints(tmp_path, legacy, already_applied):
    store = Store(tmp_path)
    project = store.start_project(store.create_project({"client_request_id": "revision",
        "topic": "revision", "mode": "demo"})["id"])
    rid = project["id"]
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(rid, project["deadline_at"])
    context = {"instruction": "Complete the source-backed report."}
    sections = {"role": "boss", "original_context": context}
    timestamp = datetime.now(timezone.utc)
    request = {"arbitration_id": "saved-revision", "research_id": rid, "source_task_id": "logical",
        "scope_kind": "turn_output", "scope_id": "report", "origin_node": "engine.validate_output",
        "reason_code": "invalid_output", "failure_fingerprint": digest(sections), "scope_revision": "original",
        "direction_epoch": 1, "control_generation": project["control_generation"], "snapshot_id": "saved-snapshot",
        "snapshot_hash": digest(sections), "target_schema_name": "MessageReply",
        "target_schema_hash": digest(MessageReply.model_json_schema()), "allowed_actions": ["request_revision"],
        "resume_point": "engine.validate_output", "provider_config_id": project["provider_config_id"],
        "credential_version": 0, "model": "fixture", "recovery_chain_id": "revision-chain",
        "created_at": timestamp.isoformat(), "judge_deadline_at": (timestamp + timedelta(minutes=10)).isoformat(),
        "expires_at": project["deadline_at"]}
    request = store.create_arbitration(request, {"sections": sections, "snapshot_hash": digest(sections)})
    claim = store.claim_arbitration(request["id"], "fixture")
    store.transition_arbitration(request["id"], "running", owner="fixture", lease_epoch=claim["lease_epoch"])
    decision = {"arbitration_id": request["id"], "snapshot_hash": request["snapshot_hash"],
        "action": "request_revision", "target_role": "boss", "instructions": "Complete the report.",
        "content_markdown": "Revise the report.", "rationale": "The report is incomplete.",
        "evidence_refs": [], "limitations": []}
    if legacy:
        decision.update(allowed_changes=["Only revise report prose."],
            acceptance_checks=["Preserve every original source citation."], unresolved_issue_ids=[])
        # An immutable historical decision must retain its old serialized
        # representation and hash, including an already applied effect.
        decision_id = request["id"] + ":decision"
        store.put("arbitration_decision", decision_id, {"decision": decision,
            "decision_hash": digest(decision)}, rid)
        request = store.transition_arbitration(request["id"], "decided", owner="fixture",
            lease_epoch=claim["lease_epoch"], decision_id=decision_id, decision_hash=digest(decision))
    else:
        request = store.decide_arbitration(request["id"], GodDecision.model_validate(decision).model_dump(),
            owner="fixture", lease_epoch=claim["lease_epoch"])
    try:
        async with AsyncSqliteSaver.from_conn_string(str(tmp_path / "cp.sqlite")) as saver:
            engine = ResearchEngine(store, control, None, None, saver)
            try:
                if already_applied:
                    await engine.arbitration.apply(request["id"], decision, effect_kind="request_revision")
                    request = store.get("arbitration_request", request["id"])
                async def produce(**args):
                    assert args["role"] == "boss" and args["agent_id"] == "boss/member-01"
                    assert args["schema"] is MessageReply
                    return {"content_markdown": args["context"]["instruction"]}
                engine.demo._produce_turn = produce
                result = await engine.recover_action(request, engine.arbitration._decision(request),
                    schema=MessageReply, context=context, agent_id="boss/member-01", role="boss",
                    task_id="logical", turn_id="reply")
                assert "Complete the report." in result["content_markdown"]
                if legacy:
                    assert "Only revise report prose." in result["content_markdown"]
                    assert "Preserve every original source citation." in result["content_markdown"]
                    assert store.get("arbitration_decision", request["decision_id"])["decision"] == decision
                revision = store.get("recovery_revision", request["id"])
                assert revision["instructions"] == result["content_markdown"]
                assert revision["status"] == "fulfilled" and revision["role"] == "boss"
                assert "allowed_changes" not in revision and "acceptance_checks" not in revision
                assert len(store.list("arbitration_effect", rid)) == 1
            finally:
                await engine.close()
    finally:
        control.close()


def test_god_prompt_preserves_candidates_and_exposes_complete_pagination_manifest():
    sections = {"candidates": {"a": {"long": "x" * 20000}}, "issues": [{"issue_id": "fix"}],
        "discussion": [{"message_id": f"m-{i}", "content_markdown": "history " + str(i)} for i in range(60)],
        "diagnostic": {"source_output": "y" * 50000}, "records": {"vote:1:a": {"candidate_id": "a"}}}
    projected = god_prompt_context(sections)
    assert projected["snapshot_excerpt"]["candidates"] == sections["candidates"]
    assert projected["snapshot_excerpt"]["records"]["votes"] == sections["records"]
    history = projected["snapshot_excerpt"]["discussion"]
    assert history["total_messages"] == 60 and len(history["recent_messages"]) == 24 and not history["complete"]
    assert projected["snapshot_excerpt"]["diagnostic"]["source_output"]["complete"] is False
    assert len(projected["available_evidence_refs"]) == 60
    assert len(projected["snapshot_manifest"]) == len(sections)
    assert "a" not in projected["available_evidence_refs"]
    assert len(sections["diagnostic"]["source_output"]) == 50000


@pytest.mark.parametrize("failure", ["path", "entrypoint", "case_collision"])
def test_god_implementation_repair_cannot_bypass_original_business_constraints(failure):
    engine = object.__new__(ResearchEngine)
    spec = ExperimentSpec(spec_id="s", version=1, question="q", hypothesis="h", fixed={"seed": 42},
        baseline="b", data={}, metrics=["mse"], design={}, monitoring={}, completion_criteria="done", deadline_at="2030-01-01T00:00:00Z")
    output = Implementation(content_markdown="code", spec_hash=digest(spec.model_dump()), files={"main.py": "pass"},
        entrypoint="main.py").model_dump()
    if failure == "path":
        output["files"] = {"../main.py": "pass"}
    elif failure == "entrypoint":
        output["entrypoint"] = "absent.py"
    else:
        output["files"]["MAIN.py"] = "different"
    # File ownership is checked before repaired source is accepted.
    assert engine.validate_output("r", "implementation", Implementation, output, {"spec": spec.model_dump()}) == output
    with pytest.raises(ValueError):
        engine.validate_recovery_output("r", "implementation", Implementation, output, {"spec": spec.model_dump()})


def test_fragment_validation_and_deterministic_merge():
    plan = split_plan()
    contract = fragment_contract(plan["parts"][0]["output_schema"])
    with pytest.raises(ValueError):
        contract.model_validate({"sections": {"first": 3}})
    with pytest.raises(ValueError, match="Unsupported"):
        fragment_contract({"type": "string", "pattern": "[a-z]+"})
    results = {name: {"sections": {name: name.upper()}} for name in ("first", "second")}
    assert merge_parts(plan, results) == {"content_markdown": "FIRST\n\nSECOND"}
    with pytest.raises(ValueError):
        merge_parts(plan, {**results, "first": {"sections": {"wrong": "bad"}}})


@pytest.mark.asyncio
@pytest.mark.parametrize("legacy_plan", [False, True])
async def test_truncated_parent_interrupts_and_children_resume_without_worker_slot(tmp_path, legacy_plan):
    store = Store(tmp_path)
    p = store.start_project(store.create_project({"client_request_id": "split", "topic": "split", "mode": "demo"})["id"])
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(p["id"], p["deadline_at"])
    try:
        async with AsyncSqliteSaver.from_conn_string(str(tmp_path / "cp.sqlite")) as saver:
            engine = ResearchEngine(store, control, None, None, saver)
            validate_plan = engine.decompositions.validate_plan
            if legacy_plan:
                # Recreate a pre-upgrade persisted plan, including the token
                # generated from its old fields, before switching to new code.
                def historical_plan(*args, **kwargs):
                    plan = validate_plan(*args, **kwargs)
                    plan["acceptance_checks"] = ["both sections and original MessageReply"]
                    for part in plan["parts"]:
                        part.update(target_role="boss", input_refs=[])
                    return plan
                engine.decompositions.validate_plan = historical_plan
            calls = []
            async def produce(**args):
                calls.append((args["role"], args["schema"].__name__, args["turn_id"]))
                assert args["schema"].__name__ != "MessageReply", "the parent already entered arbitration"
                if args["role"] == "god":
                    req = args["context"]["arbitration_request"]
                    return {"arbitration_id": req["id"], "snapshot_hash": req["snapshot_hash"],
                        "action": "decompose_task", "content_markdown": "split into two parts", "rationale": "bounded output",
                        "evidence_refs": [], "limitations": [], "plan": split_plan()}
                path = args["context"]["owned_output_paths"][0].rsplit("/", 1)[-1]
                return {"sections": {path: path.upper()}}
            engine.demo._produce_turn = produce
            async def operation(task):
                return await recover_truncated_parent(engine, p["id"], "logical", "long reply")
            parent_graph = PaperGraph(operation, saver)
            task = store.add_task(p["id"], "paper", {}, "parent")
            token = current_task.set(task)
            try:
                with pytest.raises(TaskSuspended) as suspended:
                    await parent_graph.run(task)
            finally:
                current_task.reset(token)
            engine.decompositions.validate_plan = validate_plan
            if legacy_plan:
                for child in store.list("decomposition_part", p["id"]):
                    store.patch("decomposition_part", child["id"],
                        part={**child["part"], "target_role": "implementation"})
            store.patch("task", task["id"], status="waiting_recovery", resume_token=suspended.value.resume_token)
            # A single execution slot is sufficient: the parent has returned.
            for child in store.pending_tasks():
                if child["kind"] == "decomposition_part":
                    result = await engine.decompositions.execute_part(child)
                    store.finish_task(child["id"], result=result)
                    await engine.decompositions.dispatch(p["id"])
            resumed = store.get("task", task["id"])
            assert resumed["status"] == "pending" and resumed["recovery_outcome"]["status"] == "fulfilled"
            token = current_task.set(resumed)
            try:
                result = await parent_graph.run(resumed)
            finally:
                current_task.reset(token)
            assert result == {"content_markdown": "FIRST\n\nSECOND"}
            assert sum(role == "god" for role, _, _ in calls) == 1
            assert sum(schema == "RecoveryFragment" for _, schema, _ in calls) == 2
            assert all(role == "boss" for role, schema, _ in calls if schema == "RecoveryFragment")
            before = len(store.list("recovery_resume_outbox"))
            await engine.decompositions.dispatch(p["id"])
            assert len(store.list("recovery_resume_outbox")) == before == 1
            await engine.close()
    finally:
        control.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("first_wait", ["decomposition", "evidence"])
async def test_consecutive_recovery_waits_keep_interrupt_order_across_restarts(tmp_path, first_wait):
    store = Store(tmp_path)
    project = store.start_project(store.create_project({"topic": "two recoveries", "mode": "demo",
        "client_request_id": "two-recoveries"})["id"])
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(project["id"], project["deadline_at"])
    source = tmp_path / "observation.txt"
    source.write_text("observed", encoding="utf-8")
    artifact = store.register_artifact(project["id"], source)
    parent = store.add_task(project["id"], "paper", {}, "consecutive-parent")
    calls, tokens = [], []
    async def produce(**args):
        name = args["schema"].__name__
        calls.append(name)
        assert name != "MessageReply", "the parent already entered arbitration"
        if name == "GodDecision":
            request = args["context"]["arbitration_request"]
            output = {"arbitration_id": request["id"], "snapshot_hash": request["snapshot_hash"],
                "content_markdown": "recover", "rationale": "bounded recovery"}
            if "request_evidence" in request["allowed_actions"]:
                return {**output, "action": "request_evidence", "target_role": "boss", "question": "read observation",
                    "source_refs": [artifact["id"]], "steps": ["read registered source"], "result_requirements": ["observed source"]}
            return {**output, "action": "decompose_task", "plan": split_plan()}
        if name == "EvidenceRecoveryOutput":
            return {"content_markdown": "observed", "evidence": [{"source_id": artifact["id"],
                "claim": "observed", "status": "observed"}], "limitations": []}
        part = args["context"]["owned_output_paths"][0].rsplit("/", 1)[-1]
        return {"sections": {part: part.upper()}}
    try:
        # Recreate both the engine and checkpoint connection on every resume;
        # interrupt order must depend on persisted state, not in-memory objects.
        for step in range(3):
            async with AsyncSqliteSaver.from_conn_string(str(tmp_path / "cp.sqlite")) as saver:
                engine = ResearchEngine(store, control, None, None, saver)
                engine.demo._produce_turn = produce
                try:
                    async def operation(task):
                        if first_wait == "evidence":
                            context = {"role": "boss", "evidence": [{"source_id": artifact["id"]}]}
                            decision = await engine.arbitration.resolve(research_id=project["id"], source_task_id=task["id"],
                                scope_kind="discussion", scope_id="first-evidence", reason_code="design_deadlock",
                                origin_node="discussion.collect", context=context, allowed_actions=["request_evidence"])
                            request = store.get("arbitration_request", decision["arbitration_id"])
                            first = await engine.recover_action(request, decision, context=context,
                                agent_id="boss/member-01", role="boss", task_id="first", turn_id="recover")
                        else:
                            first = await recover_truncated_parent(engine, project["id"], "first", "first reply")
                        second = await recover_truncated_parent(engine, project["id"], "second", "second reply")
                        return {"first": first, "second": second}
                    graph = PaperGraph(operation, saver)
                    task = store.get("task", parent["id"])
                    token = current_task.set(task)
                    try:
                        if step < 2:
                            with pytest.raises(TaskSuspended) as suspended:
                                await graph.run(task)
                            tokens.append(suspended.value.resume_token)
                            store.patch("task", task["id"], status="waiting_recovery", resume_token=tokens[-1], recovery_outcome=None)
                        else:
                            result = await graph.run(task)
                            assert result["first"]["content_markdown"] == ("observed" if first_wait == "evidence" else "FIRST\n\nSECOND")
                            assert result["second"] == {"content_markdown": "FIRST\n\nSECOND"}
                            store.finish_task(task["id"], result=result)
                    finally:
                        current_task.reset(token)
                    for child in store.pending_tasks():
                        if child["kind"] in {"decomposition_part", "recovery_role"}:
                            execute = engine.decompositions.execute_part if child["kind"] == "decomposition_part" else engine.decompositions.execute_evidence
                            store.finish_task(child["id"], result=await execute(child))
                    await engine.decompositions.dispatch(project["id"])
                finally:
                    await engine.close()
        assert len(set(tokens)) == 2
        assert calls.count("GodDecision") == 2
        assert calls.count("RecoveryFragment") == (2 if first_wait == "evidence" else 4)
        assert len(store.list("recovery_resume_outbox", project["id"], status="delivered")) == 2
        assert all(plan["status"] == "fulfilled" for plan in store.list("decomposition_plan", project["id"]))
        assert store.get("task", parent["id"])["status"] == "completed"
    finally:
        control.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("replace_failed_plan, legacy_parts, changed_identity", [
    (False, False, None), (True, False, None), (True, True, None),
    (True, True, "role"), (True, True, "agent_id"),
])
async def test_real_worker_capacity_one_runs_children_while_parent_waits(
        tmp_path, monkeypatch, replace_failed_plan, legacy_parts, changed_identity):
    import backend.graphs.engine as engine_module
    import backend.runtime.control as control_module
    import backend.runtime.runner as runner_module
    from backend.runtime.worker import run_worker
    store = Store(tmp_path)
    p = store.start_project(store.create_project({"client_request_id": "worker-split", "topic": "split", "mode": "demo"})["id"])
    for initial in store.pending_tasks():
        store.finish_task(initial["id"], result={"fixture": True})
    root = store.add_task(p["id"], "paper", {}, "worker-parent")
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(p["id"], p["deadline_at"])
    generations = {"god": 0, "first": 0}
    class Engine(ResearchEngine):
        def __init__(self, *args):
            super().__init__(*args)
            self.demo._produce_turn = self.produce
        async def paper(self, task):
            return await recover_truncated_parent(self, p["id"], "logical", "long reply")
        async def produce(self, **args):
            assert args["schema"].__name__ != "MessageReply", "the parent already entered arbitration"
            if args["role"] == "god":
                req = args["context"]["arbitration_request"]
                generations["god"] += 1
                plan = split_plan()
                if generations["god"] > 1:
                    plan["parts"][1]["instructions"] = "write second recovered"
                return {"arbitration_id": req["id"], "snapshot_hash": req["snapshot_hash"], "action": "decompose_task",
                    "content_markdown": "split", "rationale": "bounded", "plan": plan}
            part = args["context"]["owned_output_paths"][0].rsplit("/", 1)[-1]
            if part == "first":
                generations["first"] += 1
            if replace_failed_plan and part == "second" and "recovered" not in args["context"]["instruction"]:
                if legacy_parts:
                    for child in store.list("decomposition_part", p["id"]):
                        if child["part"]["part_id"] == "first":
                            store.patch("decomposition_part", child["id"],
                                part={**child["part"], "target_role": "boss", "input_refs": []})
                            if changed_identity:
                                other = "implementation" if changed_identity == "role" else "boss/member-02"
                                store.patch("decomposition_plan", child["plan_id"], **{changed_identity: other})
                raise RuntimeBlocked("recovery_child_output_invalid", "Fixture child failed acceptance; replace its plan")
            await asyncio.sleep(0.05)
            return {"sections": {part: part.upper()}}
    monkeypatch.setattr(engine_module, "ResearchEngine", Engine)
    monkeypatch.setattr(control_module, "ControlClient", lambda _: control)
    monkeypatch.setattr(runner_module, "RunnerClient", lambda _: None)
    monkeypatch.setenv("AUTORESEARCH_WORKER_CONCURRENCY", "1")
    worker = asyncio.create_task(run_worker(tmp_path, "fixture", "fixture"))
    try:
        async with asyncio.timeout(15):
            while store.get("task", root["id"])["status"] != "completed":
                if worker.done():
                    await worker
                await asyncio.sleep(0.05)
        assert store.get("task", root["id"])["result"] == {"content_markdown": "FIRST\n\nSECOND"}
        children = [t for t in store.list("task", p["id"]) if t["kind"] == "decomposition_part"]
        assert len(children) == (4 if changed_identity else 3 if replace_failed_plan else 2)
        assert sum(t["status"] == "completed" for t in children) == (3 if changed_identity else 2)
        assert any(e["type"] == "task.suspended" for e in store.events(p["id"]))
        assert len(store.list("arbitration_request", p["id"])) == (2 if replace_failed_plan else 1)
        assert generations["first"] == (2 if changed_identity else 1)
        if replace_failed_plan:
            chains = store.list("recovery_chain", p["id"])
            assert len(chains) == 1 and chains[0]["rounds"] == 2 and chains[0]["status"] == "fulfilled"
    finally:
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)
        control.close()
