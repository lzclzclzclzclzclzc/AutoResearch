"""Unit tests for bounded retries, guarded backoff, and state isolation in ResearchEngine._turn()."""
import asyncio
import json

import pytest

from backend.adapters.dsh import ResearchStopped, RuntimeBlocked
from backend.adapters.token_limits import MAX_OUTPUT_TOKENS
import backend.graphs.engine as engine_module
from backend.graphs.engine import (
    MAX_INVALID_OUTPUT_RETRIES,
    MAX_MODEL_RESPONSE_INVALID_RETRIES,
    MAX_TRUNCATED_RETRIES_AT_MAX,
    ResearchEngine,
)
from backend.persistence.store import Store
from backend.runtime.control import ControlSupervisor
from packages.contracts.research import MessageReply, Willingness


@pytest.fixture
def turn_runtime(tmp_path):
    store = Store(tmp_path)
    project = store.start_project(
        store.create_project({
            "client_request_id": "turn-retry-bounds",
            "topic": "retry bounds",
            "mode": "demo",
            "team": {"n": 1, "m1": 1, "m2": 1, "boss_members": 1, "k": 1},
        })["id"]
    )
    control = ControlSupervisor(tmp_path / "control")
    control.register_project(project["id"], project["deadline_at"])
    engine = ResearchEngine(store, control, None, None, None)
    try:
        yield store, project, engine
    finally:
        control.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_kind", ["invalid_output", "schema", "json_decode", "value_error"])
async def test_repeated_invalid_output_and_json_errors_stop_at_configured_bound(
    turn_runtime, monkeypatch, failure_kind
):
    store, project, engine = turn_runtime
    monkeypatch.setattr(engine_module, "REPAIR_BACKOFF_BASE_SECONDS", 0.001)
    monkeypatch.setattr(engine_module, "REPAIR_BACKOFF_CAP_SECONDS", 0.01)
    calls = []

    async def always_bad(**kwargs):
        calls.append(kwargs["turn_id"])
        if failure_kind == "invalid_output":
            raise RuntimeBlocked("invalid_output", "malformed model output")
        if failure_kind == "schema":
            return {"score": -1}
        if failure_kind == "json_decode":
            raise json.JSONDecodeError("Expecting value", "{bad", 1)
        raise ValueError("direct value failure")

    monkeypatch.setattr(engine.demo, "execute_turn", always_bad)

    with pytest.raises(RuntimeBlocked) as blocked:
        await engine.turn(
            project["id"],
            "boss/member-01",
            "boss",
            "task-1",
            "turn-1",
            Willingness,
            {"no_arbitration": True},
            publish_message=False,
        )

    assert blocked.value.code == "invalid_output"
    assert len(calls) == MAX_INVALID_OUTPUT_RETRIES + 1
    assert len(set(calls)) == len(calls)

    waits = [e for e in store.events(project["id"]) if e["type"] == "agent.retry_wait"]
    assert [e["payload"]["attempt"] for e in waits] == list(range(1, MAX_INVALID_OUTPUT_RETRIES + 1))
    assert all(e["payload"]["code"] == "invalid_output" for e in waits)
    delays = [e["payload"]["delay_seconds"] for e in waits]
    assert delays == sorted(delays)

    exhausted = [e for e in store.events(project["id"]) if e["type"] == "agent.retry_exhausted"]
    assert len(exhausted) == 1
    assert exhausted[0]["payload"]["code"] == "invalid_output"
    assert exhausted[0]["payload"]["attempts"] == MAX_INVALID_OUTPUT_RETRIES + 1
    assert exhausted[0]["payload"]["max_retries"] == MAX_INVALID_OUTPUT_RETRIES


@pytest.mark.asyncio
async def test_repeated_invalid_output_escalates_to_arbitration_when_allowed(turn_runtime, monkeypatch):
    store, project, engine = turn_runtime
    monkeypatch.setattr(engine_module, "REPAIR_BACKOFF_BASE_SECONDS", 0.0)
    monkeypatch.setattr(engine_module, "MAX_INVALID_OUTPUT_RETRIES", 2)
    calls = []
    escalations = []

    async def always_bad(**kwargs):
        calls.append(kwargs["turn_id"])
        raise RuntimeBlocked("invalid_output", "persistent schema error")

    async def fake_repair(**kwargs):
        escalations.append(kwargs)
        return {"content_markdown": "repaired by arbitration"}

    monkeypatch.setattr(engine.demo, "execute_turn", always_bad)
    monkeypatch.setattr(engine.arbitration, "repair_turn", fake_repair)

    result = await engine.turn(
        project["id"],
        "boss/member-01",
        "boss",
        "task-arb",
        "reply",
        MessageReply,
        {},
    )

    assert result == {"content_markdown": "repaired by arbitration"}
    assert len(calls) == 3
    assert len(escalations) == 1
    assert escalations[0]["reason_code"] == "invalid_output"
    assert len(store.list("turn_failure", project["id"])) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "private,expected_limits",
    [
        (True, [16384, 32768, 65536, 131072, 131072, 131072]),
        (False, [65536, 131072, 131072, 131072]),
    ],
)
async def test_repeated_model_output_truncated_bounds_retries_at_max_limit(
    turn_runtime, monkeypatch, private, expected_limits
):
    store, project, engine = turn_runtime
    monkeypatch.setattr(engine_module, "REPAIR_BACKOFF_BASE_SECONDS", 0.0)
    limits = []

    async def always_truncated(**kwargs):
        limits.append(kwargs["runtime_context"]["max_output_tokens"])
        raise RuntimeBlocked("model_output_truncated", "hit token ceiling")

    monkeypatch.setattr(engine.demo, "execute_turn", always_truncated)

    with pytest.raises(RuntimeBlocked) as blocked:
        await engine.turn(
            project["id"],
            "boss/member-01",
            "boss",
            "task-trunc",
            "turn-trunc",
            Willingness if private else MessageReply,
            {"no_arbitration": True},
            publish_message=not private,
        )

    assert blocked.value.code == "model_output_truncated"
    assert limits == expected_limits

    exhausted = [e for e in store.events(project["id"]) if e["type"] == "agent.retry_exhausted"]
    assert len(exhausted) == 1
    assert exhausted[0]["payload"]["code"] == "model_output_truncated"
    assert exhausted[0]["payload"]["max_output_tokens"] == MAX_OUTPUT_TOKENS
    assert exhausted[0]["payload"]["max_retries_at_limit"] == MAX_TRUNCATED_RETRIES_AT_MAX


@pytest.mark.asyncio
@pytest.mark.parametrize("durable", [False, True])
async def test_repeated_model_response_invalid_stops_at_configured_bound(
    turn_runtime, monkeypatch, durable
):
    store, project, engine = turn_runtime
    monkeypatch.setattr(engine_module, "MAX_MODEL_RESPONSE_INVALID_RETRIES", 3)
    calls = []

    async def always_malformed(**kwargs):
        calls.append(kwargs["turn_id"])
        raise RuntimeBlocked(
            "model_response_invalid",
            "incomplete stream response",
            provider_error_code="MALFORMED_RESPONSE",
        )

    async def fast_sleep(research_id, delay_seconds):
        await engine.guard(research_id)

    monkeypatch.setattr(engine.demo, "execute_turn", always_malformed)
    monkeypatch.setattr(engine, "_sleep_guarded", fast_sleep)

    context = {"generation_budget": {"kind": "discussion_generation", "key": "malformed-cap"}} if durable else {}
    with pytest.raises(RuntimeBlocked) as blocked:
        await engine.turn(
            project["id"],
            "paper",
            "paper",
            "task-resp",
            "reply",
            MessageReply,
            context,
        )

    assert blocked.value.code == "model_response_invalid"
    assert blocked.value.provider_error_code == "MALFORMED_RESPONSE"
    assert len(calls) == 4

    exhausted = [e for e in store.events(project["id"]) if e["type"] == "agent.retry_exhausted"]
    assert len(exhausted) == 1
    assert exhausted[0]["payload"]["code"] == "model_response_invalid"
    assert exhausted[0]["payload"]["attempts"] == 4
    assert exhausted[0]["payload"]["max_retries"] == 3


@pytest.mark.asyncio
async def test_failed_second_iteration_never_leaks_stale_result_into_generation_budget(turn_runtime, monkeypatch):
    store, project, engine = turn_runtime
    monkeypatch.setattr(engine_module, "REPAIR_BACKOFF_BASE_SECONDS", 0.0)
    calls = 0

    async def scripted_turn(**kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            return {"score": -1}
        if calls == 2:
            raise json.JSONDecodeError("unexpected EOF", "{", 1)
        return {"score": 88}

    monkeypatch.setattr(engine.demo, "execute_turn", scripted_turn)

    result = await engine.turn(
        project["id"],
        "line-01/exploration/member-01",
        "exploration",
        "task-stale",
        "score",
        Willingness,
        {"no_arbitration": True, "generation_budget": {"kind": "discussion_generation", "key": "stale-check"}},
        publish_message=False,
    )

    assert result == {"score": 88}
    assert calls == 3
    attempts = store.list("generation_budget", project["id"])[0]["attempts"]
    assert len(attempts) == 3
    assert attempts[0]["status"] == "rejected" and attempts[0]["output"] == {"score": -1}
    assert attempts[1]["status"] == "rejected" and attempts[1].get("output") is None
    assert attempts[2]["status"] == "accepted" and attempts[2]["output"] == {"score": 88}


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_mode", ["invalid_output", "json_decode", "model_output_truncated", "model_response_invalid"])
async def test_transient_failures_below_cap_succeed_on_retry(turn_runtime, monkeypatch, failure_mode):
    store, project, engine = turn_runtime
    monkeypatch.setattr(engine_module, "REPAIR_BACKOFF_BASE_SECONDS", 0.0)
    calls = 0

    async def fast_sleep(research_id, delay_seconds):
        await engine.guard(research_id)

    monkeypatch.setattr(engine, "_sleep_guarded", fast_sleep)

    async def transient(**kwargs):
        nonlocal calls
        calls += 1
        if calls <= 2:
            if failure_mode == "invalid_output":
                raise RuntimeBlocked("invalid_output", "temporary schema issue")
            if failure_mode == "json_decode":
                raise json.JSONDecodeError("bad json", "{", 1)
            if failure_mode == "model_output_truncated":
                raise RuntimeBlocked("model_output_truncated", "truncated once")
            raise RuntimeBlocked("model_response_invalid", "temporary protocol glitch")
        return {"content_markdown": "recovered reply"}

    monkeypatch.setattr(engine.demo, "execute_turn", transient)

    result = await engine.turn(
        project["id"],
        "boss/member-01",
        "boss",
        "task-ok",
        "reply",
        MessageReply,
        {"no_arbitration": True},
    )

    assert result == {"content_markdown": "recovered reply"}
    assert calls == 3
    assert not [e for e in store.events(project["id"]) if e["type"] == "agent.retry_exhausted"]


@pytest.mark.asyncio
async def test_retry_backoff_interrupts_promptly_on_stop(turn_runtime, monkeypatch):
    store, project, engine = turn_runtime
    monkeypatch.setattr(engine_module, "REPAIR_BACKOFF_BASE_SECONDS", 5.0)
    monkeypatch.setattr(engine_module, "REPAIR_BACKOFF_CAP_SECONDS", 5.0)
    calls = 0

    async def failing_then_stop(**kwargs):
        nonlocal calls
        calls += 1
        raise RuntimeBlocked("invalid_output", "malformed output")

    monkeypatch.setattr(engine.demo, "execute_turn", failing_then_stop)

    async def trigger_stop():
        await asyncio.sleep(0.15)
        engine.control.terminate(project["id"])

    stopper = asyncio.create_task(trigger_stop())
    try:
        with pytest.raises(ResearchStopped):
            await asyncio.wait_for(
                engine.turn(
                    project["id"],
                    "boss/member-01",
                    "boss",
                    "task-stop",
                    "reply",
                    MessageReply,
                    {"no_arbitration": True},
                ),
                timeout=2.0,
            )
    finally:
        await stopper

    assert calls == 1
