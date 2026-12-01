import json

import pytest

from backend.adapters.dsh import parse_final_object
from backend.adapters.output_contract import model_contract
from packages.contracts.research import MonitorDecision, ResourceAdvice, RunAssessment, StageReport


@pytest.mark.parametrize('schema,output,context', [
    (ResourceAdvice, {'content_markdown': '按等待顺序安排，实际容量由 Runner 确认。', 'priority': 0}, {}),
    (MonitorDecision, {'content_markdown': '当前窗口进度正常，继续运行。',
                       'request_early_stop': False}, {'evidence_log_hash': 'window-hash'}),
    (RunAssessment, {'content_markdown': '保留真实失败日志，交 Verify 判断证据边界。', 'action': 'package'}, {}),
    (StageReport, {'title': '阶段报告', 'content_markdown': '依据 run-1；仅一次运行，结论尚有局限。'}, {}),
])
def test_minimal_responses_keep_actions_and_full_narrative(schema, output, context):
    contract = model_contract(schema, context)
    parsed = parse_final_object(json.dumps(output), contract, finish_reason='end_turn',
                                record_repair=lambda *_: pytest.fail('Valid minimal response must not need repair'))
    assert all(parsed[key] == value for key, value in output.items())
    if schema is MonitorDecision:
        assert parsed['evidence_log_hash'] == 'window-hash'


def test_legacy_report_fields_do_not_change_report_content():
    output = StageReport.model_validate({'title': 'Saved report', 'content_markdown': 'Evidence: run-1. Limited sample.',
        'evidence_ids': ['run-1'], 'limitations': ['Limited sample.']})
    assert output.title == 'Saved report'
    assert output.content_markdown == 'Evidence: run-1. Limited sample.'
