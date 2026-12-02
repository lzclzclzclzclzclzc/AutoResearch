"""Malformed Boss fields are correctable without touching research state."""
from types import SimpleNamespace

import pytest

from backend.graphs.boss_operations import normalize_operations
from backend.graphs.engine import ResearchEngine


LINES = [
    {
        "line_id": "line-01",
        "title": "研究线 A",
        "label": "A",
        "cycle_id": "cycle-a",
    },
    {
        "line_id": "line-02",
        "title": "研究线 B",
        "label": "B",
        "cycle_id": "cycle-b",
    },
]
CONTEXT = {"research_id": "research-fixture", "lines": LINES}


@pytest.mark.parametrize("targets", [
    pytest.param(None, id="null"),
    pytest.param(False, id="boolean"),
    pytest.param(1, id="integer"),
    pytest.param(1.5, id="number"),
    pytest.param("A", id="alias-string"),
    pytest.param({}, id="empty-object"),
    pytest.param({"line-01": True}, id="object-with-valid-target-key"),
    pytest.param([], id="empty-list"),
])
def test_finish_lines_requires_nonempty_targets_list(targets):
    with pytest.raises(ValueError, match="targets"):
        normalize_operations({"targets": targets}, "finish_lines", LINES)


@pytest.mark.parametrize("target", [
    pytest.param(None, id="null"),
    pytest.param(False, id="boolean"),
    pytest.param(1, id="integer"),
    pytest.param(1.5, id="number"),
    pytest.param([], id="list"),
    pytest.param({}, id="object"),
    pytest.param("", id="empty-string"),
    pytest.param(" ", id="whitespace"),
])
@pytest.mark.parametrize("next_step", ["dispatch", "finish_lines"])
def test_line_target_requires_nonempty_string_before_catalog_lookup(target, next_step):
    output = ({"targets": [target]} if next_step == "finish_lines" else {
        "operations": [{"operation": "finish_line", "target": target}],
    })
    with pytest.raises(ValueError, match="target"):
        normalize_operations(output, next_step, LINES)


@pytest.mark.parametrize("operation", [
    pytest.param(None, id="null"),
    pytest.param(False, id="boolean"),
    pytest.param(1, id="integer"),
    pytest.param(1.5, id="number"),
    pytest.param([], id="list"),
    pytest.param({}, id="object"),
    pytest.param("", id="empty-string"),
])
def test_operation_requires_known_string_before_membership_check(operation):
    with pytest.raises(ValueError, match="operation"):
        normalize_operations({
            "operations": [{"operation": operation, "target": "line-01"}],
        }, "dispatch", LINES)


def test_finish_lines_resolves_aliases_and_deduplicates_targets():
    assert normalize_operations({
        "targets": ["line-01", "研究线 A", "A", "B", "line-02"],
    }, "finish_lines", LINES) == [
        {"operation": "finish_line", "target": "line-01"},
        {"operation": "finish_line", "target": "line-02"},
    ]


def test_dispatch_preserves_mixed_operations_and_deduplicates_aliases():
    assert normalize_operations({"operations": [
        {"operation": "research", "target": "A"},
        {"operation": "research", "target": "line-01"},
        {"operation": "finish_line", "target": "研究线 B"},
        {"operation": "finish_line", "target": "B"},
        {"operation": "report"},
        {"operation": "report"},
    ]}, "dispatch", LINES) == [
        {"operation": "research", "target": "line-01"},
        {"operation": "finish_line", "target": "line-02"},
        {"operation": "report"},
    ]


@pytest.fixture
def engine_with_sources():
    checked = []

    def source_exists(research_id, source_id):
        checked.append((research_id, source_id))
        return research_id == CONTEXT["research_id"] and source_id in {
            "artifact-a", "message-b",
        }

    engine = ResearchEngine.__new__(ResearchEngine)
    engine.store = SimpleNamespace(source_exists=source_exists)
    return engine, checked


@pytest.mark.parametrize("memory_updates", [
    pytest.param(None, id="null"),
    pytest.param(False, id="boolean"),
    pytest.param(1, id="integer"),
    pytest.param(1.5, id="number"),
    pytest.param("", id="empty-string"),
    pytest.param("shared knowledge", id="string"),
    pytest.param({}, id="empty-object"),
    pytest.param({"content_markdown": "knowledge"}, id="object"),
])
def test_memory_updates_requires_list_before_source_validation(engine_with_sources, memory_updates):
    engine, checked = engine_with_sources
    with pytest.raises(ValueError, match="memory_updates"):
        engine.validate_discussion_output("boss", {
            "content_markdown": "Generate a stage report.",
            "memory_updates": memory_updates,
        }, CONTEXT, "report")
    assert checked == []


@pytest.mark.parametrize("optional_fields", [{}, {"memory_updates": []}], ids=["omitted", "empty"])
def test_memory_updates_may_be_omitted_or_empty(engine_with_sources, optional_fields):
    engine, checked = engine_with_sources
    output = {"content_markdown": "Generate a stage report.", **optional_fields}
    assert engine.validate_discussion_output("boss", output, CONTEXT, "report") == output
    assert checked == []


def test_shared_knowledge_preserves_valid_content_and_checks_each_source(engine_with_sources):
    engine, checked = engine_with_sources
    output = {
        "content_markdown": "Report the observed comparison.",
        "memory_updates": [{
            "content_markdown": "The comparison remains subject to the reported limitations.",
            "source_ids": ["artifact-a", "message-b"],
            "title": "Comparison",
            "status": "unverified",
            "conditions": "Only applies to the observed dataset.",
        }],
    }
    assert engine.validate_discussion_output("boss", output, CONTEXT, "report") == output
    assert checked == [
        (CONTEXT["research_id"], "artifact-a"),
        (CONTEXT["research_id"], "message-b"),
    ]


def test_shared_knowledge_still_rejects_nonexistent_sources(engine_with_sources):
    engine, checked = engine_with_sources
    with pytest.raises(ValueError, match="来源"):
        engine.validate_discussion_output("boss", {
            "content_markdown": "Report the comparison.",
            "memory_updates": [{
                "content_markdown": "A claim with a missing source.",
                "source_ids": ["artifact-a", "missing-artifact"],
            }],
        }, CONTEXT, "report")
    assert checked == [
        (CONTEXT["research_id"], "artifact-a"),
        (CONTEXT["research_id"], "missing-artifact"),
    ]
