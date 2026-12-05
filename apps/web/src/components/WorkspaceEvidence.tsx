import { useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { ArrowDownToLine, ArrowUpRight } from 'lucide-react';
import { api, items, label, time } from '../api';
import type { Data } from '../api';
import { Empty, ErrorNotice } from '../App';
import { Markdown } from './Markdown';

const EVENT_LABELS: Record<string, string> = {
  'task.arbitration_retry': '已重新检查仲裁现场',
  'task.external_input_retry': '已重新读取外部条件',
  'task.retry_wait': '暂时故障，正在自动重试',
  'dependency.waiting': '等待内部研究线产物',
  'dependency.ready': '内部依赖协调结果已就绪',
  'dependency.coordination_requested': '已请求 Boss 协调内部依赖',
  'dependency.coordination_failed': '内部依赖协调未完成',
  'dependency.cancelled': '内部依赖恢复已取消',
  'arbitration.requested': '已请求 God 仲裁',
  'arbitration.started': 'God 开始仲裁',
  'arbitration.capacity_wait': 'God 等待模型容量',
  'arbitration.capacity_acquired': 'God 已取得模型容量',
  'arbitration.retry_wait': '等待仲裁重试',
  'arbitration.decided': 'God 已裁决，等待应用',
  'arbitration.applied': 'God 仲裁已采用',
  'arbitration.stale': '仲裁现场已变化',
  'arbitration.cancelled': '仲裁已取消',
  'arbitration.needs_external_input': '仲裁缺少外部条件',
  'arbitration.exhausted': '自动恢复已耗尽',
  'task.decomposed': '已创建拆分任务',
  'task.reassembled': '拆分结果已通过验收',
  'task.waiting_recovery': '等待仲裁子任务',
  'task.recovery_ready': '自动恢复结果已就绪',
  'arbitration.applying': '正在应用 God 仲裁',
  'task.suspended': '等待自动恢复',
  'task.resumed': '自动恢复已继续',
  'research.completed': '研究已完成',
  'research.terminated': '研究已终止',
  'research.terminating': '研究正在终止',
  'boss.tasks_materialized': 'Boss 决议已下发',
  'handoff.accepted': '交接已送达',
  'handoff.consumed': '已读取交接',
  'handoff.cancelled': '交接已取消',
  'outbox.delivered': '交付已确认',
  'message.delivered': '消息已送达',
  'research.created': '研究已创建',
  'research.started': '研究已启动',
  'research.blocked': '研究需要处理',
  'agent.cancelled': 'Agent 任务已中断',
  'agent.started': 'Agent 开始任务',
  'agent.completed': 'Agent 完成任务',
  'agent.failed': 'Agent 任务失败',
  'line.phase_changed': '研究线进入新阶段',
  'message.completed': '交流消息已记录',
  'message.interrupted': '交流内容已中断',
  'tool.started': 'Agent 调用工具',
  'tool.completed': '工具调用完成',
  'tool.failed': '工具调用失败',
  'message.delta': '交流内容生成中',
  'verification.completed': '验证完成',
  'boss.decision_created': 'Boss 决策已记录',
  'report.completed': '阶段报告已生成',
  'experiment.started': '正式实验已启动',
  'experiment.stopped': '实验已退出',
  'allocation.granted': '资源已分配',
  'memory.version_created': '共享记忆已更新',
};

export function eventLabel(type: string, payload: Data = {}): string {
  if (type === 'agent.cancelled' && payload.cancellation_reason === 'experiment_finished') {
    return payload.exit_confirmed === true
      ? '实验结束，进度监控已停止'
      : '实验结束，监控退出待确认';
  }
  if (type === 'watchdog.scope_closed') return '诊断目标已结束';
  if (type === 'watchdog.cancelled') return '诊断已取消';
  return EVENT_LABELS[type] || type;
}

export function Evidence({ snapshot }: { snapshot: Data }) {
  const runs: Data[] = snapshot.runs || [];
  const submissions: Data[] = snapshot.submissions || [];

  return (
    <div className="evidence-pane">
      <h2>
        实验运行 <span className="count">{runs.length}</span>
      </h2>
      {runs.length ? (
        runs.map(r => (
          <details className="evidence-record" key={r.run_id || r.id}>
            <summary>
              <div>
                <strong>{r.line_id || r.run_id || r.id}</strong>
                <small>
                  {time(r.started_at)} · {r.observation || '科学观察待记录'}
                </small>
              </div>
              <span>{label(r.status)}</span>
            </summary>
            <pre>{JSON.stringify(r, null, 2)}</pre>
            {r.artifact_ids?.map((a: string) => (
              <a
                key={a}
                href={`/api/artifacts/${encodeURIComponent(a)}`}
                target="_blank"
                rel="noreferrer"
              >
                下载运行产物 <ArrowUpRight size={12} />
              </a>
            ))}
          </details>
        ))
      ) : (
        <Empty title="尚无正式实验">
          方案冻结并取得资源授权后，原 Implementation 启动实验。
        </Empty>
      )}

      <h2>
        提交包与验证 <span className="count">{submissions.length}</span>
      </h2>
      {submissions.length ? (
        submissions.map(s => (
          <details className="evidence-record" key={s.submission_id || s.id}>
            <summary>
              <strong>Submission · {s.submission_id || s.id}</strong>
              <span>v{s.version || 1}</span>
            </summary>
            <pre>{JSON.stringify(s, null, 2)}</pre>
          </details>
        ))
      ) : (
        <Empty title="尚无送验提交">
          计划、代码、运行、结果与 Verify 结论会绑定具体版本。
        </Empty>
      )}
    </div>
  );
}

export function Memory({ researchId, asOf }: { researchId: string; asOf?: number }) {
  const q = useQuery({
    queryKey: ['memory', researchId],
    queryFn: () => api(`/api/research/${researchId}/memory`),
    refetchInterval: 5000,
  });

  const candidates =
    asOf === undefined
      ? items(q.data)
      : (q.data?.history || [])
          .filter((n: Data) => n.created_at && new Date(n.created_at).getTime() <= asOf)
          .sort((a: Data, b: Data) => (a.memory_version || 0) - (b.memory_version || 0));

  const nodes: Data[] = [
    ...new Map<string, Data>(
      candidates.map((n: Data): [string, Data] => [n.node_id || n.id, n]),
    ).values(),
  ];
  const [chosen, setChosen] = useState('');
  const current = nodes.find(n => (n.node_id || n.id) === chosen) || nodes[0];

  const tree: Data[] = [];
  const visited = new Set<string>();
  const ids = new Set(nodes.map(n => n.node_id || n.id));
  const visit = (node: Data, depth: number) => {
    const key = node.node_id || node.id;
    if (visited.has(key)) return;
    visited.add(key);
    tree.push({ ...node, depth });
    nodes.filter(n => n.parent_id === key).forEach(n => visit(n, depth + 1));
  };
  nodes.filter(n => !n.parent_id || !ids.has(n.parent_id)).forEach(n => visit(n, 0));
  nodes.forEach(n => visit(n, 0));

  return (
    <div className="memory-pane">
      <h2>
        共享记忆 <span className="muted small">仅 Boss 维护</span>
      </h2>
      <ErrorNotice error={q.error} retry={() => void q.refetch()} />
      {nodes.length ? (
        <div className="memory-layout">
          <div className="memory-tree">
            {tree.map(n => {
              const nodeKey = n.node_id || n.id;
              return (
                <button
                  key={nodeKey}
                  style={{ paddingLeft: `${12 + n.depth * 8}px` }}
                  className={nodeKey === (current?.node_id || current?.id) ? 'selected' : ''}
                  onClick={() => setChosen(nodeKey)}
                >
                  {n.title || n.path || n.node_id}
                </button>
              );
            })}
          </div>
          <article>
            <h3>{current?.title || current?.path}</h3>
            <span className="small muted">
              v{current?.version || 1} · {label(current?.status)}
            </span>
            <Markdown content={current?.content_markdown || current?.content || ''} />
            <details>
              <summary>来源与版本</summary>
              <pre>{JSON.stringify(current, null, 2)}</pre>
            </details>
          </article>
        </div>
      ) : (
        <Empty title="Boss 尚未写入共享记忆">
          记忆保留结论状态、适用条件、原始贡献者与证据来源。
        </Empty>
      )}
    </div>
  );
}

export function Reports({ reports }: { reports: Data[] }) {
  return (
    <div className="reports-pane">
      <h2>阶段报告</h2>
      {reports.length ? (
        reports.map(r => {
          const artifactId = r.artifact_id || r.artifact_ids?.[0];
          return (
            <article className="report" key={r.report_id || r.id}>
              <div className="section-heading">
                <h3>{r.title || '当前进展报告'}</h3>
                <span className="small muted">{time(r.created_at)}</span>
              </div>
              <Markdown content={r.content_markdown || r.content || ''} />
              {artifactId && (
                <a
                  className="button"
                  href={`/api/artifacts/${encodeURIComponent(artifactId)}`}
                  target="_blank"
                  rel="noreferrer"
                >
                  <ArrowDownToLine size={14} />
                  下载报告
                </a>
              )}
              <details>
                <summary>冻结的证据快照</summary>
                <pre>{JSON.stringify(r.snapshot || r.evidence_snapshot || r, null, 2)}</pre>
              </details>
            </article>
          );
        })
      ) : (
        <Empty title="还没有阶段报告">
          Paper 按 Boss 下发的冻结证据快照写作，可与后续研究并行。
        </Empty>
      )}
    </div>
  );
}
