"""Formal experiments read explicitly bound inputs from isolated attempt directories."""
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver

from backend.adapters.dsh import RuntimeBlocked
from backend.graphs.engine import ResearchEngine
from backend.persistence.store import Store
from backend.runtime.control import ControlSupervisor
from backend.runtime.runner import RunnerSupervisor
from backend.services.credentials import CredentialService
from packages.contracts.research import ExperimentSpec


CSV = "data/raw/winequality-red.csv"
PROGRAM = '''import json, os
from pathlib import Path
input_dir = os.environ["AUTORESEARCH_INPUT_DIR"]
workspace = Path(os.environ["AUTORESEARCH_WORKSPACE_DIR"]).resolve()
assert workspace == Path.cwd().resolve()
value = (Path(input_dir) / "data/raw/winequality-red.csv").read_text(encoding="utf-8") if input_dir else "synthetic"
Path("metrics.json").write_text(json.dumps({"value": value, "input_dir": input_dir, "workspace": str(workspace)}), encoding="utf-8")
'''


@pytest.fixture
async def runtime(tmp_path, monkeypatch, request):
    selected = tmp_path / "选择 数据" if getattr(request, "param", True) else None
    if selected:
        (selected / CSV).parent.mkdir(parents=True)
        (selected / CSV).write_text("quality\n7\n", encoding="utf-8")
    store = Store(tmp_path / "managed")
    project = store.start_project(store.create_project({
        "client_request_id": "formal-inputs", "topic": "input path fixture", "mode": "demo",
        "workspace_path": str(selected) if selected else None, "max_runtime_seconds": 120,
        "team": {"n": 1, "m1": 1, "m2": 1, "boss_members": 1, "k": 1},
    })["id"])
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(project["id"], project["deadline_at"])
    runner = RunnerSupervisor(store.data_dir, control)
    spec = ExperimentSpec(spec_id="input-spec", version=1, question="read selected input",
        fixed={"fixture": 1}, metrics=["value"], deadline_at=project["deadline_at"], discussion_protocol=2)
    store.put("spec", spec.spec_id, spec.model_dump(), project["id"])
    store.put("cycle", "cycle", {"line_id": "line-01", "direction_epoch": 1, "k": 1,
        "completed_verify_rounds": 0, "status": "active"}, project["id"])
    store.update_line(project["id"], "line-01", cycle_id="cycle", active_spec_id=spec.spec_id)
    checkpoint = AsyncSqliteSaver.from_conn_string(str(tmp_path / "checkpoints.sqlite"))
    saver = await checkpoint.__aenter__()
    engine = ResearchEngine(store, control, runner, CredentialService(store.data_dir, store), saver)
    state = {"research_id": project["id"], "line_id": "line-01", "spec_id": spec.spec_id,
        "direction_epoch": 1, "cycle_id": "cycle", "revision": 1, "task_id": "input-task"}
    scene = SimpleNamespace(engine=engine, store=store, runner=runner, state=state, selected=selected,
        contexts=[])
    original = engine.demo._produce_turn
    async def model(**args):
        output = await original(**args)
        if args["schema"].__name__ == "Implementation":
            scene.contexts.append(args["context"])
            output.update(files={"main.py": PROGRAM}, entrypoint="main.py")
        return output
    monkeypatch.setattr(engine.demo, "_produce_turn", model)
    try:
        yield scene
    finally:
        await engine.close()
        await checkpoint.__aexit__(None, None, None)
        runner.close()
        control.close()


async def implement(scene):
    scene.state.update(await scene.engine.implement(scene.state))


async def run(scene):
    scene.state.update(await scene.engine.organize(scene.state))
    scene.state.update(await scene.engine.run_experiment(scene.state))
    result = scene.store.get("run", scene.state["run_id"])
    assert result["state"] == "completed", result.get("error") or scene.runner.collect(result["id"])["text"]
    metrics = json.loads((Path(result["cwd"]) / "metrics.json").read_text(encoding="utf-8"))
    return result, metrics


@pytest.mark.asyncio
async def test_formal_child_reads_selected_nested_csv_without_ancestor_search(runtime):
    scene = runtime
    decoy = scene.store.data_dir / CSV
    decoy.parent.mkdir(parents=True)
    decoy.write_text("wrong ancestor dataset", encoding="utf-8")
    before = (scene.selected / CSV).read_bytes()
    await implement(scene)
    result, metrics = await run(scene)
    assert metrics["value"] == "quality\n7\n"
    assert Path(metrics["workspace"]) == Path(result["cwd"])
    assert result["input_dir"] == str(scene.selected.resolve())
    assert not Path(result["cwd"]).is_relative_to(scene.selected)
    assert (scene.selected / CSV).read_bytes() == before
    assert not (scene.selected / "metrics.json").exists()
    assert decoy.read_text(encoding="utf-8") == "wrong ancestor dataset"


@pytest.mark.asyncio
@pytest.mark.parametrize("runtime", [False], indirect=True)
async def test_unconfigured_input_and_workspace_do_not_inherit_parent_values(runtime, monkeypatch):
    monkeypatch.setenv("AUTORESEARCH_INPUT_DIR", "unrelated-parent-input")
    monkeypatch.setenv("AUTORESEARCH_WORKSPACE_DIR", "unrelated-parent-output")
    await implement(runtime)
    result, metrics = await run(runtime)
    assert metrics["value"] == "synthetic"
    assert metrics["input_dir"] == ""
    assert result["input_dir"] is None
    assert runtime.contexts[0]["runtime_paths"]["input_dir"] is None
    assert Path(metrics["workspace"]) == Path(result["cwd"])


@pytest.mark.asyncio
async def test_input_binding_survives_setting_change_code_repair_and_experiment_retry(runtime, tmp_path):
    scene = runtime
    await implement(scene)
    other = tmp_path / "replacement-input"
    (other / CSV).parent.mkdir(parents=True)
    (other / CSV).write_text("quality\n99\n", encoding="utf-8")
    scene.store.update_project(scene.state["research_id"], workspace_path=str(other))
    first, first_metrics = await run(scene)
    scene.state["experiment_attempt"] = 2
    retry, retry_metrics = await run(scene)
    scene.state["code_attempt"] = 2
    await implement(scene)
    repaired, repaired_metrics = await run(scene)
    assert first_metrics["value"] == retry_metrics["value"] == repaired_metrics["value"] == "quality\n7\n"
    assert len({first["cwd"], retry["cwd"], repaired["cwd"]}) == 3
    assert all(result["input_dir"] == str(scene.selected.resolve()) for result in (first, retry, repaired))
    assert len(scene.contexts) == 2
    assert all(context["runtime_paths"]["input_dir"] == str(scene.selected.resolve()) for context in scene.contexts)
    assert scene.store.get("implementation", scene.state["implementation_id"])["input_dir"] == str(scene.selected.resolve())


@pytest.mark.asyncio
async def test_missing_configured_root_blocks_new_run_before_admission(runtime, tmp_path):
    scene = runtime
    await implement(scene)
    scene.selected.rename(tmp_path / "moved-input")
    scene.state.update(await scene.engine.organize(scene.state))
    with pytest.raises(RuntimeBlocked) as error:
        await scene.engine.run_experiment(scene.state)
    assert error.value.code == "research_input_unavailable"
    assert not scene.runner.status()["runs"]
    assert not scene.store.list("experiment_run", scene.state["research_id"])


@pytest.mark.asyncio
async def test_completed_attempt_rejoins_after_input_is_moved(runtime, tmp_path):
    scene = runtime
    await implement(scene)
    first, metrics = await run(scene)
    scene.selected.rename(tmp_path / "moved-input")
    scene.state.update(await scene.engine.run_experiment(scene.state))
    replay = scene.store.get("run", scene.state["run_id"])
    assert replay["id"] == first["id"]
    assert replay["cwd"] == first["cwd"]
    assert replay["input_dir"] == first["input_dir"]
    assert json.loads((Path(replay["cwd"]) / "metrics.json").read_text(encoding="utf-8")) == metrics
    assert len(scene.runner.status()["runs"]) == 1


@pytest.mark.asyncio
async def test_generation_and_code_repair_receive_identical_runtime_path_contract(runtime):
    scene = runtime
    await implement(scene)
    initial_implementation_id = scene.state["implementation_id"]
    scene.state["code_attempt"] = 2
    await implement(scene)
    assert len(scene.contexts) == 2
    initial, corrected = [context["runtime_paths"] for context in scene.contexts]
    assert initial == corrected
    assert initial["input_dir"] == str(scene.selected.resolve())
    assert initial["input_env"] == "AUTORESEARCH_INPUT_DIR"
    assert initial["workspace_env"] == "AUTORESEARCH_WORKSPACE_DIR"
    assert initial_implementation_id != scene.state["implementation_id"]
    for implementation_id in (initial_implementation_id, scene.state["implementation_id"]):
        assert scene.store.get("implementation", implementation_id)["input_dir"] == initial["input_dir"]
