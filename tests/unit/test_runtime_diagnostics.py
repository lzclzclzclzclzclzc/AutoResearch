import json

import pytest

from backend.adapters.runtime_diagnostics import exception_diagnostics, safe_text, sanitize_diagnostics


def test_escaped_prompts_and_nested_json_credentials_are_redacted():
    prompt = "Private first line\nHe said \"hello\"; it's confidential"
    nested = json.dumps(json.dumps({"api_key": "nested-secret"}))
    diagnostic = safe_text(repr(prompt) + "\n" + nested, (prompt,))
    assert "Private first line" not in diagnostic
    assert "nested-secret" not in diagnostic


@pytest.mark.parametrize("url", [
    "HTTPS://user:pass@host.invalid/file?signature=private-value#private-fragment",
    r"https:\/\/host.invalid\/file?signature=private-value",
])
def test_access_urls_are_redacted_in_native_exception_formats(url):
    text = safe_text(url)
    assert "private-value" not in text
    assert "private-fragment" not in text
    assert "user:pass" not in text
    assert "host.invalid" in text


def test_stderr_keeps_last_failure_after_redaction_and_bounding():
    text = "earlier noise\n" * 2000 + "FATAL_LAST_LINE\nAuthorization: Bearer private-value"
    details = exception_diagnostics(RuntimeError("stderr tail:\n" + text), "start_runtime")
    assert "FATAL_LAST_LINE" in details["stderr_tail"]
    assert "private-value" not in json.dumps(details)
    assert len(details["stderr_tail"]) < 4200


@pytest.mark.parametrize("phase", [[], {}, 17, None])
def test_invalid_phase_is_ignored_without_losing_exception(phase):
    assert sanitize_diagnostics({"phase": phase, "exception_type": "TransportClosedError"}) == {
        "exception_type": "TransportClosedError"}


def test_exception_chain_has_no_locals_or_source_text():
    try:
        try:
            raise ValueError("cause")
        except ValueError as cause:
            private_local = "not part of the error"
            raise RuntimeError("outer") from cause
    except RuntimeError as error:
        details = exception_diagnostics(error, "run_turn")
    assert details["causes"][0]["exception_type"] == "ValueError"
    assert private_local not in json.dumps(details)
    assert all(set(frame) == {"file", "function", "line"} for frame in details["traceback"])
