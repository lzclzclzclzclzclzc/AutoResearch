import assert from 'node:assert/strict';
import test from 'node:test';
import { label } from '../apps/web/src/api.ts';
import { projectHistory } from '../apps/web/src/history.ts';

test('completed monitor cleanup is distinguished from cancellation and unconfirmed exit', () => {
  assert.equal(label({status:'interrupted',cancellation_reason:'experiment_finished',exit_confirmed:true}), '监控已结束');
  assert.equal(label({status:'interrupted',exit_confirmed:true}), '已中断');
  assert.equal(label({status:'unknown',cancellation_reason:'experiment_finished',exit_confirmed:false}), '状态待核验');
  assert.equal(label({status:'failed',cancellation_reason:'experiment_finished',exit_confirmed:true}), '失败');
});

test('monitor reason appears in history only after its exit receipt', () => {
  const execution = {id:'model',execution_attempt_id:'model-1',agent_id:'line-01/implementation',
    started_at:'2026-12-01T03:00:00Z',status:'interrupted',cancellation_reason:'experiment_finished',exit_confirmed:true};
  const snapshot = {project:{created_at:execution.started_at},executions:[execution]};
  const events = [
    {seq:1,type:'agent.started',execution_id:'model-1',occurred_at:execution.started_at,payload:{}},
    {seq:2,type:'agent.cancelled',execution_id:'model-1',occurred_at:'2026-12-01T03:01:00Z',
      payload:{code:'monitor_run_finished',cancellation_reason:'experiment_finished',exit_confirmed:true}},
  ];
  const active = projectHistory(snapshot,events,1).executions[0];
  assert.equal(active.cancellation_reason,undefined);
  assert.equal(label(active),'运行中');
  const ended = projectHistory(snapshot,events,2).executions[0];
  assert.equal(ended.cancellation_reason,'experiment_finished');
  assert.equal(label(ended),'监控已结束');
});
