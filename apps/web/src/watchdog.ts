import type { Data } from './api';

export const watchdogStatus: Record<string,string> = {
  pending: '待诊断', diagnosing: '诊断中', awaiting_progress: '等待实际进展',
  repaired: '已验证修复', needs_attention: '需要处理', cancelled: '已取消', scope_closed: '诊断目标已结束',
};
export const watchdogClosure: Record<string,string> = {
  line_completed: '研究线已经结束，本次诊断随之结束。',
  project_completed: '研究项目已经结束，本次诊断随之结束。',
  project_stopped: '研究项目已停止，本次诊断已取消。',
  project_paused: '研究项目已暂停，本次诊断已取消。',
  line_removed: '原研究线已移除，本次诊断已取消。',
  direction_changed: '研究方向已经变化，本次诊断已取消。',
  cycle_changed: '研究线已进入新周期，本次诊断已取消。',
  control_generation_changed: '控制服务已切换到新的执行批次，本次诊断已取消。',
  deadline_reached: '研究时间已到期，本次诊断已取消。',
  line_finish_requested: '研究线已进入收尾，本次诊断已取消。',
};
export const watchdogAction: Record<string,string> = {
  inject_prompt: '向原 Agent 补充修订提示', resume_task: '接续原任务', restore_line_task: '恢复研究线检查点',
  redeliver_handoff: '补投已提交的交接', reconcile_run: '核对实验真实状态',
};

/** A replay never borrows the current repair result or operation receipts. */
export function projectWatchdog(events: Data[], seq: number): { watchdog_events: Data[]; watchdog_actions: Data[] } {
  const records = new Map<string,Data>();
  const operations = new Map<string,Data>();
  for (const event of events.filter(event => event.seq <= seq).sort((a,b) => a.seq-b.seq)) {
    if (!event.type?.startsWith('watchdog.')) continue;
    const record = event.payload?.event;
    const id = record?.id || record?.event_id;
    if (id) {
      const prior = records.get(id);
      records.set(id, {...record,created_at:prior?.created_at || event.occurred_at,
        created_event_seq:prior?.created_event_seq || event.seq,last_activity_at:event.occurred_at,last_activity_seq:event.seq});
    }
    const operation = event.payload?.operation;
    if (event.type === 'watchdog.action_applied' && operation?.id) {
      operations.set(operation.id, {...operation,applied_at:event.occurred_at,applied_event_seq:event.seq});
    }
  }
  return {watchdog_events:[...records.values()],watchdog_actions:[...operations.values()]};
}
