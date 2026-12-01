import json
from pathlib import Path

import pytest
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver

from backend.graphs.decomposition import fragment_contract
from backend.graphs.engine import ResearchEngine
from backend.graphs.recovery_schema import saved_turn_failure
from backend.graphs.tasks import PaperGraph, TaskSuspended, current_task
from backend.persistence.store import Store
from backend.runtime.control import ControlSupervisor
from packages.contracts.research import StageReport, digest


def historical_report_schema():
    document = json.loads((Path(__file__).parents[1] / "fixtures/legacy_stage_report.schema.json").read_text(encoding="utf-8"))
    contract = fragment_contract(document)
    contract.__name__ = "StageReport"
    return contract


def historical_report_plan(schema_hash):
    return {"target_schema_hash": schema_hash, "parts": [
        {"part_id": "body", "instructions": "Write the report body.",
            "output_schema": {"type": "object", "properties": {"content_markdown": {"type": "string"}},
                "required": ["content_markdown"]}, "allowed_write_paths": ["/content_markdown"]},
        {"part_id": "limitations", "instructions": "State the existing limitations.",
            "output_schema": {"type": "object", "properties": {"limitations": {"type": "array", "items": {"type": "string"}}},
                "required": ["limitations"]}, "allowed_write_paths": ["/limitations"]},
    ], "merge_plan": {"strategy": "json_fields", "order": ["body", "limitations"],
        "base_output": {"title": "Saved report", "evidence_ids": []}}}


def test_saved_failure_schema_compatibility_does_not_cross_original_scope(tmp_path):
    store = Store(tmp_path)
    rid = store.create_project({"client_request_id": "scoped-failure", "topic": "scope"})["id"]
    document = historical_report_schema().model_json_schema()
    sections = {"target_schema": document}
    store.put("arbitration_snapshot", "snapshot", {"arbitration_id": "saved",
        "sections": sections, "snapshot_hash": digest(sections)}, rid)
    store.put("arbitration_request", "saved", {"source_task_id": "root", "target_schema_name": "StageReport",
        "target_schema_hash": digest(document), "snapshot_id": "snapshot", "snapshot_hash": digest(sections)}, rid)
    arguments = {"research_id": rid, "agent_id": "paper/member-01", "task_id": "logical",
        "turn_id": "reply:watchdog-1:recovery-2", "schema": StageReport,
        "context": {"instruction": "Original task", "recovery_generation": 2}, "source_task_id": "root"}
    identity = "turn-failure-" + digest([rid, arguments["agent_id"], arguments["task_id"],
        arguments["turn_id"], document, arguments["context"]])
    store.put("turn_failure", identity, {"agent_id": arguments["agent_id"], "task_id": arguments["task_id"],
        "turn_id": arguments["turn_id"], "target_schema_hash": digest(document)}, rid)
    assert saved_turn_failure(store, **arguments)["id"] == identity
    for changed in (
        {"research_id": "other"}, {"agent_id": "paper/member-02"}, {"task_id": "other"},
        {"source_task_id": "other-root"}, {"turn_id": "other-turn"},
        {"turn_id": "reply:watchdog-2:recovery-2"}, {"turn_id": "reply:watchdog-1:recovery-3"},
        {"context": {"instruction": "Changed task", "recovery_generation": 2}},
        {"context": {"instruction": "Original task", "recovery_generation": 3}},
    ):
        assert saved_turn_failure(store, **{**arguments, **changed}) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("action, invalid_legacy_base", [
    ("decompose_task", False), ("decompose_task", True), ("repair_output", False), ("request_revision", False),
])
async def test_saved_report_recovery_survives_schema_upgrade_without_new_parent_or_god_turn(tmp_path, action, invalid_legacy_base):
    store = Store(tmp_path)
    project = store.start_project(store.create_project({"client_request_id": "schema-upgrade",
        "topic": "schema upgrade", "mode": "demo"})["id"])
    rid, agent_id = project["id"], "paper/member-01"
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(rid, project["deadline_at"])
    root = store.add_task(rid, "paper", {}, "saved-report-root")
    root = store.patch("task", root["id"], watchdog_recovery_generation=1, recovery_generation=2)
    context = {"instruction": "Complete the saved report."}
    scoped_context = {**context, "recovery_generation": 2}
    scoped_turn = "report:watchdog-1:recovery-2"
    historical = historical_report_schema()
    reason = "model_output_truncated" if action == "decompose_task" else "invalid_output"
    diagnostic = {"code": reason, "message": "Persisted original failure"}
    failure_id = "turn-failure-" + digest([rid, agent_id, "logical-report", scoped_turn,
        historical.model_json_schema(), scoped_context])
    store.put("turn_failure", failure_id, {"reason_code": reason, "diagnostic": diagnostic,
        "agent_id": agent_id, "task_id": "logical-report", "turn_id": scoped_turn,
        "target_schema_hash": digest(historical.model_json_schema())}, rid)
    calls = []
    async def produce(**args):
        calls.append((args["role"], args["schema"].__name__))
        if args["role"] == "god":
            request = args["context"]["arbitration_request"]
            decision = {"arbitration_id": request["id"], "snapshot_hash": request["snapshot_hash"],
                "action": action, "content_markdown": "Complete the saved report.", "rationale": "Existing sources suffice."}
            if action == "decompose_task":
                plan = historical_report_plan(request["target_schema_hash"])
                if invalid_legacy_base:
                    plan["merge_plan"]["base_output"]["evidence_ids"] = False
                return {**decision, "plan": plan}
            if action == "repair_output":
                return {**decision, "target_schema_hash": request["target_schema_hash"],
                    "output": {"title": "Saved report", "content_markdown": "BODY", "evidence_ids": [], "limitations": []}}
            return {**decision, "target_role": "paper", "instructions": "Complete the report with the existing citations."}
        if args["schema"].__name__ == "RecoveryFragment":
            return {"content_markdown": "BODY"} if args["context"]["owned_output_paths"] == ["/content_markdown"] else {"limitations": []}
        assert action == "request_revision" and args["context"].get("god_revision_of"), "A saved failure must not regenerate the parent"
        return {"title": "Saved report", "content_markdown": "BODY"}
    try:
        async with AsyncSqliteSaver.from_conn_string(str(tmp_path / "cp.sqlite")) as saver:
            engine = ResearchEngine(store, control, None, None, saver)
            engine.demo._produce_turn = produce
            try:
                token = current_task.set(root)
                try:
                    if action == "decompose_task":
                        async def original_operation(task):
                            return await engine.turn(rid, agent_id, "paper", "logical-report", "report", historical, context)
                        with pytest.raises(TaskSuspended) as interrupted:
                            await PaperGraph(original_operation, saver).run(root)
                        store.patch("task", root["id"], status="waiting_recovery", resume_token=interrupted.value.resume_token)
                    else:
                        await engine.arbitration.resolve(research_id=rid, source_task_id="logical-report",
                            scope_kind="turn_output", scope_id=f"{agent_id}:logical-report:{scoped_turn}", reason_code=reason,
                            origin_node="engine.validate_output", context={"agent_id": agent_id, "role": "paper",
                                "original_task": {"task_id": "logical-report", "turn_id": scoped_turn},
                                "original_context": scoped_context, "diagnostic": diagnostic}, target_schema=historical,
                            allowed_actions=["repair_output", "request_revision", "decompose_task", "needs_external_input"])
                finally:
                    current_task.reset(token)
                saved_request = store.list("arbitration_request", rid)[0]
                saved_snapshot = store.get("arbitration_snapshot", saved_request["snapshot_id"])
            finally:
                await engine.close()
        async with AsyncSqliteSaver.from_conn_string(str(tmp_path / "cp.sqlite")) as saver:
            engine = ResearchEngine(store, control, None, None, saver)
            engine.demo._produce_turn = produce
            try:
                if action == "decompose_task":
                    for child in store.pending_tasks():
                        if child["kind"] == "decomposition_part":
                            store.finish_task(child["id"], result=await engine.decompositions.execute_part(child))
                    await engine.decompositions.dispatch(rid)
                    plan = store.list("decomposition_plan", rid)[0]
                    assert plan["resume_token"] == interrupted.value.resume_token
                    if invalid_legacy_base:
                        assert plan["status"] == "failed"
                        assert "array" in plan["errors"][0]
                        assert len(store.list("arbitration_request", rid)) == 1
                        return
                async def current_operation(task):
                    return await engine.turn(rid, agent_id, "paper", "logical-report", "report", StageReport, context)
                resumed = store.get("task", root["id"])
                token = current_task.set(resumed)
                try:
                    result = await PaperGraph(current_operation, saver).run(resumed)
                finally:
                    current_task.reset(token)
                assert result == {"title": "Saved report", "content_markdown": "BODY"}
                assert len(store.list("arbitration_request", rid)) == 1
                assert sum(role == "god" for role, _ in calls) == 1
                assert sum(name == "StageReport" for _, name in calls) == int(action == "request_revision")
                assert store.get("arbitration_snapshot", saved_request["snapshot_id"]) == saved_snapshot
            finally:
                await engine.close()
    finally:
        control.close()
