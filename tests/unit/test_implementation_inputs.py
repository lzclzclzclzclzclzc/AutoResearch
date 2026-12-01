"""Generated experiment code receives a stable input root for its frozen spec."""
from pathlib import Path

import pytest

from backend.graphs.engine import ResearchEngine
from backend.persistence.store import Store
from packages.contracts.research import ExperimentSpec


@pytest.mark.asyncio
@pytest.mark.parametrize("legacy_config_echo", [False, True])
async def test_implementation_and_repairs_use_the_same_input_binding(tmp_path, legacy_config_echo):
    selected = tmp_path / "selected inputs"
    replacement = tmp_path / "different inputs"
    selected.mkdir()
    replacement.mkdir()
    store = Store(tmp_path / "managed")
    project = store.start_project(store.create_project({
        "topic": "Stable input paths", "mode": "demo", "client_request_id": "input-paths",
        "workspace_path": str(selected),
    })["id"])
    spec = ExperimentSpec(spec_id="spec", version=1, question="input fixture", fixed={"seed": 1},
        hypothesis="fixture", baseline="none", data={}, design={}, monitoring={},
        completion_criteria="exit", metrics=["value"], deadline_at=project["deadline_at"])
    store.put("spec", "spec", spec.model_dump(), project["id"])
    engine = ResearchEngine.__new__(ResearchEngine)
    engine.store = store
    contexts = []
    async def line_open(*args):
        pass
    async def author(rid, agent, role, task, turn, schema, context, **kwargs):
        contexts.append(context)
        # Even a settings change during generation cannot retarget a repair.
        store.update_project(rid, workspace_path=str(replacement))
        output = {"files": {"main.py": "print('fixture')"}, "entrypoint": "main.py"}
        if legacy_config_echo:
            output["actual_config"] = {"seed": 9 if len(contexts) == 1 else 1}
        return output
    engine.line_open, engine.turn = line_open, author
    state = {"research_id": project["id"], "line_id": "line-01", "spec_id": "spec",
        "direction_epoch": 1, "revision": 1, "task_id": "task", "cycle_id": "cycle"}
    first = await engine.implement(state)
    repaired = await engine.implement({**state, "code_attempt": 2})
    assert len(contexts) == 2
    assert not store.list("implementation_config_repair", project["id"])
    for context in contexts:
        assert context["runtime_paths"]["input_dir"] == str(selected.resolve())
        assert context["runtime_paths"]["input_env"] == "AUTORESEARCH_INPUT_DIR"
        assert context["runtime_paths"]["workspace_env"] == "AUTORESEARCH_WORKSPACE_DIR"
    for result in (first, repaired):
        implementation = store.get("implementation", result["implementation_id"])
        assert implementation["input_dir"] == str(selected.resolve())
        assert Path(implementation["cwd"]).is_relative_to(store.data_dir)

    store.put("spec", "next-spec", {**spec.model_dump(), "spec_id": "next-spec"}, project["id"])
    await engine.implement({**state, "spec_id": "next-spec", "revision": 2})
    assert contexts[-1]["runtime_paths"]["input_dir"] == str(replacement.resolve())
