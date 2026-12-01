import copy
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from backend.graphs.recovery_schema import compatible_schema, saved_target_schema
from packages.contracts.research import StageReport, digest


def old_report():
    return json.loads((Path(__file__).parents[1] / "fixtures/legacy_stage_report.schema.json").read_text(encoding="utf-8"))


def test_recovery_schema_compatibility_requires_exact_reviewed_versions():
    historical = old_report()
    assert compatible_schema(StageReport, historical)
    changed = copy.deepcopy(historical)
    changed["properties"]["evidence_ids"]["maxItems"] = 1
    assert not compatible_schema(StageReport, changed)
    class FutureReport:
        @classmethod
        def model_json_schema(cls):
            document = StageReport.model_json_schema()
            document["properties"]["future_requirement"] = {"type": "string"}
            document["required"].append("future_requirement")
            return document
    FutureReport.__name__ = "StageReport"
    assert not compatible_schema(FutureReport, historical)


@pytest.mark.parametrize("mutation", ["snapshot", "schema", "schema_name", "research", "arbitration"])
def test_historical_target_requires_unchanged_authorized_snapshot(mutation):
    document = old_report()
    sections = {"target_schema": document, "role": "paper"}
    request = {"id": "saved", "research_id": "research", "snapshot_id": "snapshot",
        "target_schema_name": "StageReport", "target_schema_hash": digest(document), "snapshot_hash": digest(sections)}
    snapshot = {"research_id": "research", "arbitration_id": "saved",
        "snapshot_hash": digest(sections), "sections": sections}
    store = SimpleNamespace(get=lambda kind, identity: snapshot)
    assert saved_target_schema(store, request, StageReport) == document
    if mutation == "snapshot":
        snapshot["sections"]["role"] = "boss"
    elif mutation == "schema":
        document["properties"]["content_markdown"]["maxLength"] = 1
        request["target_schema_hash"] = digest(document)
        request["snapshot_hash"] = snapshot["snapshot_hash"] = digest(sections)
    elif mutation == "research":
        snapshot["research_id"] = "other"
    elif mutation == "schema_name":
        request["target_schema_name"] = "OtherReport"
    else:
        snapshot["arbitration_id"] = "other"
    with pytest.raises(ValueError, match="approved saved schema"):
        saved_target_schema(store, request, StageReport)
