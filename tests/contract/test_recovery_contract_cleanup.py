from packages.contracts.research import DecompositionPlan, GodDecision, MessageReply, digest


def revision(**extra):
    return {
        "arbitration_id": "saved-revision", "snapshot_hash": "frozen",
        "action": "request_revision", "target_role": "boss",
        "content_markdown": "Revise the incomplete report.",
        "rationale": "The existing sources support a complete response.",
        "instructions": "Complete the report using the existing sources.", **extra,
    }


def test_revision_accepts_instructions_without_repeating_constraints():
    result = GodDecision.model_validate(revision()).model_dump()
    assert result["instructions"] == "Complete the report using the existing sources."


def test_legacy_revision_constraints_survive_normalization_and_revalidation():
    legacy = revision(allowed_changes=["Only revise the report prose."],
                      acceptance_checks=["Keep all original source citations."])
    result = GodDecision.model_validate(legacy).model_dump()
    assert "Only revise the report prose." in result["instructions"]
    assert "Keep all original source citations." in result["instructions"]
    assert "allowed_changes" not in result and "acceptance_checks" not in result
    assert GodDecision.model_validate(result).model_dump() == result
    assert legacy["instructions"] == "Complete the report using the existing sources."


def test_decomposition_accepts_owned_outputs_without_role_or_check_echoes():
    plan = {"target_schema_hash": digest(MessageReply.model_json_schema()),
        "parts": [{"part_id": "body", "instructions": "Write the report.",
            "output_schema": {"type": "object", "properties": {"content_markdown": {"type": "string"}},
                "required": ["content_markdown"]}, "allowed_write_paths": ["/content_markdown"]}],
        "merge_plan": {"strategy": "json_fields", "order": ["body"]}}
    assert DecompositionPlan.model_validate(plan).parts[0].part_id == "body"
