"""A submitted line needs an explicit scientific disposition before reporting."""
import asyncio

import pytest
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver

from backend.graphs.discussion_v2 import MemberDiscussion
from backend.graphs.engine import ResearchEngine
from backend.persistence.store import Store
from backend.runtime.control import ControlSupervisor
from packages.contracts.research import DiscussionFinal


@pytest.fixture
async def scene(tmp_path):
    store = Store(tmp_path)
    project = store.start_project(store.create_project({
        "topic": "Boss report closure", "mode": "demo",
        "client_request_id": "boss-report-closure",
        "team": {"n": 2, "m1": 1, "m2": 1, "boss_members": 1},
    })["id"])
    rid = project["id"]
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(rid, project["deadline_at"])
    store.put("cycle", "submitted-cycle", {
        "line_id": "line-02", "objective": "existing study",
        "direction_epoch": 1, "status": "waiting_boss",
    }, rid)
    store.update_line(rid, "line-02", cycle_id="submitted-cycle", phase="waiting_boss")
    submission = store.put("submission", "submitted-result", {
        "line_id": "line-02", "cycle_id": "submitted-cycle",
        "content_markdown": "Actual result awaiting Boss decision",
    }, rid)
    payload = {"line_id": "line-02", "cycle_id": "submitted-cycle",
        "submission_id": submission["id"]}
    context = {**payload, "research_id": rid, "lines": store.lines(rid),
        "submission": submission, "deadline_at": project["deadline_at"]}
    task = store.add_task(rid, "boss", payload, "submitted-result:boss")
    async with AsyncSqliteSaver.from_conn_string(str(tmp_path / "cp.sqlite")) as saver:
        runtime = ResearchEngine(store, control, None, None, saver)
        try:
            yield runtime, task, context
        finally:
            await runtime.close()
    control.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("step,operations", [
    ("report", []),
    ("dispatch", [{"operation": "report"}]),
    ("dispatch", [{"operation": "finish_line", "target": "line-01"},
        {"operation": "report"}]),
])
async def test_report_cannot_abandon_submitted_source_before_effects(scene, step, operations):
    runtime, task, context = scene
    store, rid = runtime.store, task["research_id"]
    discussion = {"protocol_version": 2, "next_step": step, "final_output": {
        "content_markdown": "All finished; publish report", "operations": operations}}
    with pytest.raises(ValueError, match="line-02"):
        await runtime.apply_discussion_boss(task, discussion, context)
    assert store.get("line", f"{rid}:line-02")["phase"] == "waiting_boss"
    assert not store.get("boss_operation_plan", task["id"])
    assert not store.list("boss_decision", rid)
    assert not store.list("boss_operation", rid)
    assert not any(item["kind"] == "paper" for item in store.list("task", rid))


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["finish_line", "research", "change_direction"])
async def test_report_only_god_output_is_corrected_before_source_disposition_and_report(scene, operation):
    runtime, task, context = scene
    store, rid = runtime.store, task["research_id"]
    report_only = {"content_markdown": "All finished; publish report", "memory_updates": []}
    explicit = {"operation": operation, "target": "研究线 2"}
    if operation == "change_direction":
        explicit["objective"] = "Study the new direction"
    corrected = {"content_markdown": "Explicit disposition and stage report",
        "operations": [explicit, {"operation": "report"}]}
    final_attempts = 0

    async def produce(**arguments):
        nonlocal final_attempts
        name = arguments["schema"].__name__
        if name == "DiscussionTurn":
            return {"content_markdown": "Review the submitted result",
                "end_vote": {"final_output": report_only}}
        if name == "EndBallot":
            return {"approve": True, "next_step": "report"}
        assert name == "DiscussionFinal"
        final_attempts += 1
        assert not store.list("boss_decision", rid)
        assert not any(item["kind"] == "paper" for item in store.list("task", rid))
        if final_attempts > 1:
            assert "line-02" in arguments["prompt"]
            assert "finish_line" in arguments["prompt"]
            assert "research" in arguments["prompt"]
        return {"next_step": "report", "final_output": report_only} if final_attempts <= 4 else {
            "next_step": "dispatch", "final_output": corrected}

    runtime.demo._produce_turn = produce
    discussion = await MemberDiscussion(runtime).run(rid, "submitted-boss-discussion", "boss",
        ["boss/member-01"], context, None, ["boss/member-01"])
    assert discussion["next_step"] == "dispatch"
    assert discussion["final_output"] == corrected
    assert final_attempts == 5
    state = store.get("discussion_state", "submitted-boss-discussion")
    assert state["failed_end_votes"] == 3
    assert all(vote["failure_kind"] == "handoff_invalid" for vote in state["votes"])
    budget = next(item for item in store.list("generation_budget", rid)
        if len(item["attempts"]) == 5)
    assert [item["status"] for item in budget["attempts"]] == [
        "rejected", "rejected", "rejected", "rejected", "accepted"]
    decision = await runtime.apply_discussion_boss(task, discussion, context)
    line = store.get("line", f"{rid}:line-02")
    reports = [item for item in store.list("task", rid) if item["kind"] == "paper"]
    assert len(reports) == 1
    assert decision["operations"][0]["target"] == "line-02"
    if operation == "finish_line":
        assert line["finish_requested"] is True
        assert not any(item["kind"] == "line" for item in store.list("task", rid))
    else:
        assert line["phase"] == "exploration"
        assert not line.get("finish_requested")
        assert line["cycle_id"] != "submitted-cycle"
        assert line["direction_epoch"] == (2 if operation == "change_direction" else 1)
        assert len([item for item in store.list("task", rid) if item["kind"] == "line"]) == 1
    await runtime.apply_discussion_boss(task, discussion, {**context, "lines": store.lines(rid)})
    assert len([item for item in store.list("task", rid) if item["kind"] == "paper"]) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("step,malformed,field", [
    pytest.param("finish_lines", {"targets": None}, "targets", id="null-targets"),
    pytest.param("dispatch", {"operations": [
        {"operation": "finish_line", "target": ["line-02"]}]}, "target", id="list-target"),
    pytest.param("dispatch", {"operations": [
        {"operation": ["finish_line"], "target": "line-02"}]}, "operation", id="list-operation"),
    pytest.param("finish_lines", {"targets": ["line-02"], "memory_updates": None},
        "memory_updates", id="null-memory-updates"),
])
async def test_malformed_god_fields_are_corrected_before_boss_effects(scene, step, malformed, field):
    runtime, task, context = scene
    store, rid = runtime.store, task["research_id"]
    corrected = {"content_markdown": "Finish the submitted line", "targets": ["line-02"],
        "memory_updates": []}
    invalid = {"next_step": step, "final_output": {"content_markdown": "Finish the submitted line",
        **malformed}}
    final_attempts = 0

    async def produce(**arguments):
        nonlocal final_attempts
        name = arguments["schema"].__name__
        if name == "DiscussionTurn":
            return {"content_markdown": "Review the submitted result",
                "end_vote": {"final_output": corrected}}
        if name == "EndBallot":
            return {"approve": False, "next_step": "finish_lines"}
        assert name == "DiscussionFinal"
        final_attempts += 1
        assert final_attempts <= 2
        assert not store.get("line", f"{rid}:line-02").get("finish_requested")
        assert not store.get("boss_operation_plan", task["id"])
        assert not store.list("boss_decision", rid)
        if final_attempts == 1:
            return invalid
        assert "上次输出校验失败" in arguments["prompt"]
        assert field in arguments["prompt"].split("上次输出校验失败", 1)[1]
        return {"next_step": "finish_lines", "final_output": corrected}

    runtime.demo._produce_turn = produce
    discussion = await MemberDiscussion(runtime).run(rid, "malformed-boss-discussion", "boss",
        ["boss/member-01"], context, None, ["boss/member-01"])
    assert final_attempts == 2
    assert discussion["next_step"] == "finish_lines"
    assert discussion["final_output"] == corrected
    budget = next(item for item in store.list("generation_budget", rid) if len(item["attempts"]) == 2)
    assert [item["status"] for item in budget["attempts"]] == ["rejected", "accepted"]
    assert field in budget["attempts"][0]["error"]
    assert not store.get("boss_operation_plan", task["id"])
    decision = await runtime.apply_discussion_boss(task, discussion, context)
    assert decision["operations"] == [{"operation": "finish_line", "target": "line-02"}]
    assert store.get("boss_operation_plan", task["id"])["final_output"] == corrected
    assert store.get("line", f"{rid}:line-02")["finish_requested"] is True


@pytest.mark.asyncio
async def test_internal_type_error_is_not_retried_as_model_output(scene):
    runtime, task, context = scene
    calls = 0
    failure = TypeError("internal validator bug")

    async def produce(**arguments):
        nonlocal calls
        calls += 1
        assert calls == 1
        return {"next_step": "finish_lines", "final_output": {
            "content_markdown": "Finish the submitted line", "targets": ["line-02"]}}

    def validate(output):
        runtime.validate_discussion_output("boss", output["final_output"], context, output["next_step"])
        raise failure

    runtime.demo._produce_turn = produce
    with pytest.raises(TypeError) as caught:
        await runtime._turn(task["research_id"], "boss/member-01", "boss", task["id"], "god:final",
            DiscussionFinal, {**context, "discussion_protocol": 2},
            publish_message=False, output_validator=validate)
    assert caught.value is failure
    assert calls == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("source_is_active", [False, True])
async def test_stage_reports_remain_valid_for_global_and_active_line_contexts(scene, source_is_active):
    runtime, task, context = scene
    store, rid = runtime.store, task["research_id"]
    if source_is_active:
        store.update_line(rid, "line-02", phase="implementation")
        context["lines"] = store.lines(rid)
    else:
        context = {"research_id": rid, "lines": context["lines"]}
        task = {**task, "payload": {}}
    output = {"content_markdown": "Report the current stage"}
    runtime.validate_discussion_output("boss", output, context, "report")
    decision = await runtime.apply_discussion_boss(task, {"protocol_version": 2,
        "next_step": "report", "final_output": output}, context)
    assert decision["operations"] == [{"operation": "report"}]
    assert not store.get("line", f"{rid}:line-02").get("finish_requested")
    assert len([item for item in store.list("task", rid) if item["kind"] == "paper"]) == 1


@pytest.mark.asyncio
async def test_finish_project_without_prior_paper_creates_executable_report_once(scene, monkeypatch):
    runtime, task, context = scene
    store, rid = runtime.store, task["research_id"]
    discussion = {"protocol_version": 2, "next_step": "finish_project",
        "final_output": {"content_markdown": "Research is complete"}}
    await runtime.apply_discussion_boss(task, discussion, context)
    reports = [item for item in store.list("task", rid) if item["kind"] == "paper"]
    assert len(reports) == 1
    paper = reports[0]
    assert paper["status"] == "pending"
    assert all(line["phase"] == "completed" for line in store.lines(rid))
    assert store.project(rid)["status"] == "running"
    frozen = store.get("report_snapshot", paper["payload"]["snapshot_id"])
    assert frozen["snapshot"]["submission"]["id"] == context["submission"]["id"]
    assert frozen["snapshot"]["submissions"] == [context["submission"]]
    assert frozen["snapshot"]["decision"]["next_step"] == "finish_project"
    await runtime.apply_discussion_boss(task, discussion, context)
    assert [item["id"] for item in store.list("task", rid) if item["kind"] == "paper"] == [paper["id"]]
    # Only Paper remains: exercise the actual worker completion gate and the
    # real Paper publication path, using the demo model and in-process control.
    from backend.runtime import worker
    for other in store.list("task", rid):
        if other["id"] != paper["id"]:
            store.finish_task(other["id"])
    started, release = asyncio.Event(), asyncio.Event()
    write_paper = ResearchEngine.paper

    async def held_paper(engine, task):
        started.set()
        await release.wait()
        return await write_paper(engine, task)

    monkeypatch.setattr(ResearchEngine, "paper", held_paper)
    monkeypatch.setattr("backend.runtime.control.ControlClient", lambda _: runtime.control)
    monkeypatch.setattr("backend.runtime.runner.RunnerClient", lambda _: None)
    monkeypatch.setattr(worker.signal, "signal", lambda *args: None)
    running = asyncio.create_task(worker.run_worker(store.data_dir, "unused", "unused"))
    try:
        await asyncio.wait_for(started.wait(), timeout=10)
        assert store.get("task", paper["id"])["status"] == "running"
        assert store.project(rid)["status"] == "running"
        assert not store.list("report", rid)
        release.set()

        async def completed():
            while store.project(rid)["status"] != "completed":
                await asyncio.sleep(0.05)

        await asyncio.wait_for(completed(), timeout=10)
        published = store.get("report", paper["id"])
        assert published["status"] == "completed"
        assert published["snapshot_id"] == frozen["id"]
        assert store.artifact(published["artifact_id"])
        assert store.get("task", paper["id"])["status"] == "completed"
    finally:
        release.set()
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["pending", "running", "completed", "failed",
    "cancelled", "retry_wait", "waiting_recovery"])
async def test_finish_project_does_not_repeat_a_previously_requested_paper(scene, status):
    runtime, task, context = scene
    store, rid = runtime.store, task["research_id"]
    stage_task = {**task, "id": "earlier-stage-report", "payload": {}}
    await runtime.apply_discussion_boss(stage_task, {"protocol_version": 2, "next_step": "report",
        "final_output": {"content_markdown": "Stage report"}},
        {"research_id": rid, "lines": store.lines(rid)})
    prior = next(item for item in store.list("task", rid) if item["kind"] == "paper")
    store.patch("task", prior["id"], status=status)
    await runtime.apply_discussion_boss(task, {"protocol_version": 2, "next_step": "finish_project",
        "final_output": {"content_markdown": "Research is complete"}}, context)
    reports = [item for item in store.list("task", rid) if item["kind"] == "paper"]
    assert len(reports) == 1
    assert reports[0]["id"] == prior["id"]
    assert len(store.list("report_snapshot", rid)) == 1


async def finish_lines_individually(runtime, task, context):
    store, rid = runtime.store, task["research_id"]
    for line_id in ("line-01", "line-02"):
        finishing = {**task, "id": f"finish-{line_id}", "payload": {"line_id": line_id}}
        source = {"research_id": rid, "lines": store.lines(rid), "line_id": line_id}
        if line_id == "line-02":
            source = {**context, "lines": store.lines(rid)}
        await runtime.apply_discussion_boss(finishing, {"protocol_version": 2,
            "next_step": "dispatch", "final_output": {"content_markdown": "Finish this line",
                "operations": [{"operation": "finish_line", "target": line_id}]}}, source)
    for other in store.list("task", rid):
        store.finish_task(other["id"])


def isolated_worker(runtime, monkeypatch):
    from backend.runtime import worker
    monkeypatch.setattr("backend.runtime.control.ControlClient", lambda _: runtime.control)
    monkeypatch.setattr("backend.runtime.runner.RunnerClient", lambda _: None)
    monkeypatch.setattr(worker.signal, "signal", lambda *args: None)
    return asyncio.create_task(worker.run_worker(runtime.store.data_dir, "unused", "unused"))


async def wait_until(predicate):
    async def poll():
        while not predicate():
            await asyncio.sleep(0.05)
    await asyncio.wait_for(poll(), timeout=10)


@pytest.mark.asyncio
async def test_individually_finished_lines_publish_one_complete_report_before_completion(scene, monkeypatch):
    runtime, task, context = scene
    store, rid = runtime.store, task["research_id"]
    attachment = store.data_dir / "first-line-result.txt"
    attachment.write_text("Measured evidence from the first line", encoding="utf-8")
    artifact = store.register_artifact(rid, attachment, "text/plain")
    store.put("submission", "first-line-result", {"line_id": "line-01",
        "content_markdown": "Earlier measured result", "artifact_ids": [artifact["id"]]}, rid)
    for identity, line_id in (("first-verification", "line-01"), ("last-verification", "line-02")):
        store.put("verification", identity, {"line_id": line_id, "passed": True,
            "content_markdown": "Verified measured evidence"}, rid)
    await finish_lines_individually(runtime, task, context)
    assert not any(item["kind"] == "paper" for item in store.list("task", rid))
    started, release = asyncio.Event(), asyncio.Event()
    write_paper = ResearchEngine.paper

    async def held_paper(engine, paper_task):
        started.set()
        await release.wait()
        return await write_paper(engine, paper_task)

    monkeypatch.setattr(ResearchEngine, "paper", held_paper)
    running = isolated_worker(runtime, monkeypatch)
    try:
        await wait_until(lambda: started.is_set() or store.project(rid)["status"] == "completed")
        assert started.is_set(), "Worker completed the project without dispatching its missing Paper"
        papers = [item for item in store.list("task", rid) if item["kind"] == "paper"]
        assert len(papers) == 1
        paper = papers[0]
        assert paper["status"] == "running"
        assert store.project(rid)["status"] == "running"
        assert not store.list("report", rid)
        frozen = store.get("report_snapshot", paper["payload"]["snapshot_id"])
        assert {item["id"] for item in frozen["snapshot"]["submissions"]} == {
            "first-line-result", "submitted-result"}
        assert {item["id"] for item in frozen["snapshot"]["verifications"]} == {
            "first-verification", "last-verification"}
        assert {item["artifact_id"] for item in frozen["artifacts"]} == {artifact["id"]}
        release.set()
        await wait_until(lambda: store.project(rid)["status"] == "completed")
        published = store.get("report", paper["id"])
        assert published["status"] == "completed"
        assert store.artifact(published["artifact_id"])
        assert len([item for item in store.list("task", rid) if item["kind"] == "paper"]) == 1
        assert len(store.list("report_snapshot", rid)) == 1
    finally:
        release.set()
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)
