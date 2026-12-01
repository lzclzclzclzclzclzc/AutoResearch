"""Replay only the exact schema versions retired by the contract simplification.

The manifest fingerprints the exported contracts before and after the reviewed
field removals. Historical documents come from verified persisted snapshots; a
new unrelated schema change does not inherit this compatibility permission.
"""
from functools import lru_cache
import json
from pathlib import Path

from packages.contracts.research import digest


@lru_cache(maxsize=1)
def _versions():
    return json.loads(Path(__file__).with_name("recovery_schema_versions.json").read_text(encoding="utf-8"))


def compatible_schema(schema, document):
    current_hash = digest(schema.model_json_schema())
    supplied_hash = digest(document)
    if supplied_hash == current_hash:
        return True
    versions = _versions().get(schema.__name__, {})
    return versions.get("current") == current_hash and supplied_hash in versions.get("historical", [])


def saved_target_schema(store, request, schema):
    current = schema.model_json_schema()
    if request.get("target_schema_hash") == digest(current):
        return current
    snapshot = store.get("arbitration_snapshot", request.get("snapshot_id", ""))
    if (snapshot and request.get("target_schema_name") == schema.__name__
            and snapshot.get("research_id") == request["research_id"]
            and snapshot.get("arbitration_id") == request["id"]):
        sections = snapshot.get("sections", {})
        snapshot_hash = digest(sections)
        document = sections.get("target_schema")
        if (snapshot_hash == snapshot.get("snapshot_hash") == request["snapshot_hash"]
                and isinstance(document, dict) and digest(document) == request["target_schema_hash"]
                and compatible_schema(schema, document)):
            return document
    raise ValueError("Recovery changed the original output contract without an approved saved schema")


def historical_schema_candidates(store, research_id, schema, source_task_id):
    versions = _versions().get(schema.__name__, {})
    if versions.get("current") != digest(schema.model_json_schema()):
        return
    seen = set()
    requests = sorted(store.list("arbitration_request", research_id, source_task_id=source_task_id),
        key=lambda request: request.get("created_at", ""), reverse=True)
    for request in requests:
        schema_hash = request.get("target_schema_hash")
        if (request.get("target_schema_name") != schema.__name__
                or schema_hash not in versions["historical"] or schema_hash in seen):
            continue
        try:
            document = saved_target_schema(store, request, schema)
        except ValueError:
            continue
        seen.add(schema_hash)
        yield document


def saved_turn_failure(store, research_id, agent_id, task_id, turn_id, schema, context, source_task_id):
    for document in historical_schema_candidates(store, research_id, schema, source_task_id):
        identity = "turn-failure-" + digest([research_id, agent_id, task_id, turn_id, document, context])
        failure = store.get("turn_failure", identity)
        if (failure and failure.get("agent_id") == agent_id and failure.get("task_id") == task_id
                and failure.get("turn_id") == turn_id and failure.get("target_schema_hash") == digest(document)):
            return failure
    return None
