import { useEffect, useMemo, useRef, useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import {
  ArrowDownToLine,
  ArrowUpRight,
  Clock3,
  FileText,
  History,
  LayoutGrid,
  MessageSquare,
  Pause,
  Play,
  Workflow,
} from 'lucide-react';
import { api, ensureSession, label, terminal, write } from './api';
import type { Data } from './api';
import { Empty, ErrorNotice } from './App';
import { activeArbitration, arbitrationPhase } from './arbitrations';
import Chat from './components/Chat';
import ResearchGraph from './components/ResearchGraph';
import { Evidence, Memory, Reports, eventLabel } from './components/WorkspaceEvidence';
import WorkspaceHeader, { LiveDuration } from './components/WorkspaceHeader';
import WorkspacePanels from './components/WorkspacePanels';
import { projectHistory } from './history';
import { timelineQueryOptions } from './timeline';

const eventTypes = [
  'watchdog.blocked',
  'watchdog.diagnosing',
  'watchdog.diagnosed',
  'watchdog.progress_verified',
  'watchdog.diagnostic_failed',
  'watchdog.scope_closed',
  'watchdog.cancelled',
  'watchdog.action_applied',
  'conversation.created',
  'conversation.participants_added',
  'discussion.finalized',
  'research.started',
  'research.paused',
  'research.resumed',
  'research.terminating',
  'research.terminated',
  'research.completed',
  'research.blocked',
  'line.phase_changed',
  'agent.started',
  'agent.completed',
  'agent.failed',
  'agent.cancelled',
  'message.started',
  'message.delta',
  'message.completed',
  'message.interrupted',
  'message.delivered',
  'handoff.created',
  'handoff.accepted',
  'handoff.consumed',
  'handoff.cancelled',
  'outbox.delivered',
  'boss.tasks_materialized',
  'discussion.round_started',
  'vote.recorded',
  'group.decision_created',
  'tool.started',
  'tool.completed',
  'tool.failed',
  'allocation.queued',
  'allocation.granted',
  'allocation.starting',
  'allocation.released',
  'experiment.started',
  'experiment.metric',
  'experiment.stopped',
  'experiment.failed',
  'verification.completed',
  'boss.decision_created',
  'memory.version_created',
  'report.completed',
  'arbitration.requested',
  'arbitration.started',
  'arbitration.capacity_wait',
  'arbitration.capacity_acquired',
  'arbitration.retry_wait',
  'arbitration.decided',
  'arbitration.applied',
  'arbitration.applying',
  'arbitration.stale',
  'arbitration.cancelled',
  'arbitration.needs_external_input',
  'arbitration.exhausted',
  'task.decomposed',
  'task.reassembled',
  'task.suspended',
  'task.resumed',
  'task.waiting_recovery',
  'task.recovery_ready',
  'task.retry_wait',
  'task.arbitration_retry',
  'task.external_input_retry',
  'dependency.waiting',
  'dependency.ready',
  'dependency.coordination_requested',
  'dependency.coordination_failed',
  'dependency.cancelled',
];

const WORKSPACE_TABS: [string, string, typeof Workflow][] = [
  ['organization', '研究组织', Workflow],
  ['evidence', '实验与证据', LayoutGrid],
  ['memory', '共享记忆', FileText],
  ['reports', '阶段报告', FileText],
];

const EMPTY_OBJECT: Data = {};
const EMPTY_ARRAY: Data[] = [];
const STREAM_INVALIDATE_DELAY_MS = 350;
const STRUCTURAL_INVALIDATE_DELAY_MS = 200;
const SSE_RECONNECT_BASE_MS = 1000;
const SSE_RECONNECT_MAX_MS = 30000;
const STRUCTURAL_QUERY_KEYS = [
  'snapshot',
  'timeline',
  'conversations',
  'edge-messages',
  'agent-executions',
  'tool-calls',
  'arbitrations',
  'arbitration',
  'memory',
  'reports',
] as const;

export function isDeltaStreamEvent(eventType?: string): boolean {
  return eventType === 'message.delta';
}

export function sseReconnectDelayMs(attempt: number): number {
  return Math.min(SSE_RECONNECT_MAX_MS, SSE_RECONNECT_BASE_MS * 2 ** Math.max(0, attempt));
}

export default function Workspace({ history = false }: { history?: boolean }) {
  const { id = '' } = useParams();
  const client = useQueryClient();
  const [tab, setTab] = useState('organization');
  const [mobilePane, setMobilePane] = useState('graph');
  const [connected, setConnected] = useState(false);
  const [error, setError] = useState<unknown>();
  const [busy, setBusy] = useState('');
  const [exportUrl, setExportUrl] = useState('');
  const [streamRevision, setStreamRevision] = useState(0);
  const [replaySeq, setReplaySeq] = useState(0);
  const [playing, setPlaying] = useState(false);
  const seq = useRef(0);
  const reconnectAttempt = useRef(0);

  const snapshot = useQuery({
    queryKey: ['snapshot', id],
    queryFn: () => api(`/api/research/${id}/snapshot`),
    refetchInterval: history ? false : 4000,
  });
  const control = useQuery({
    queryKey: ['control', id],
    queryFn: () => api(`/api/research/${id}/control-status`),
    refetchInterval: 1000,
    retry: false,
  });
  const timeline = useQuery(timelineQueryOptions(id, history));

  useEffect(() => {
    seq.current = 0;
    reconnectAttempt.current = 0;
    setConnected(false);
  }, [id, history]);

  useEffect(() => {
    if (!snapshot.data || history) return;
    seq.current = Math.max(seq.current, snapshot.data.snapshot_seq || 0);
    let closedByEffect = false;
    let reconnecting = false;
    let deltaTimer: ReturnType<typeof setTimeout> | null = null;
    let structuralTimer: ReturnType<typeof setTimeout> | null = null;
    let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
    const deltaConversations = new Set<string>();
    const deltaEdges = new Set<string>();
    let deltaFallback = false;

    const clearDeltaQueue = () => {
      if (deltaTimer) {
        clearTimeout(deltaTimer);
        deltaTimer = null;
      }
      deltaConversations.clear();
      deltaEdges.clear();
      deltaFallback = false;
    };

    const source = new EventSource(`/api/research/${id}/events?after=${seq.current}`);
    const receive = (event: MessageEvent) => {
      let item: Data;
      try {
        item = JSON.parse(event.data);
      } catch {
        return;
      }
      if (item.seq && item.seq <= seq.current) return;
      seq.current = Math.max(seq.current, item.seq || 0);
      const kind = item.type || event.type;

      if (isDeltaStreamEvent(kind)) {
        if (item.conversation_id) deltaConversations.add(String(item.conversation_id));
        if (item.edge_id) deltaEdges.add(String(item.edge_id));
        if (!item.conversation_id && !item.edge_id) deltaFallback = true;
        if (!deltaTimer) {
          deltaTimer = setTimeout(() => {
            const convIds = [...deltaConversations];
            const edgeIds = [...deltaEdges];
            const needsFallback = deltaFallback;
            deltaConversations.clear();
            deltaEdges.clear();
            deltaFallback = false;
            deltaTimer = null;
            for (const convId of convIds) {
              void client.invalidateQueries({ queryKey: ['messages', convId] });
            }
            for (const edgeId of edgeIds) {
              void client.invalidateQueries({ queryKey: ['edge-messages', id, edgeId] });
            }
            if (needsFallback) {
              void client.invalidateQueries({ queryKey: ['messages'] });
            }
          }, STREAM_INVALIDATE_DELAY_MS);
        }
        return;
      }

      if (!structuralTimer) {
        structuralTimer = setTimeout(() => {
          clearDeltaQueue();
          for (const key of STRUCTURAL_QUERY_KEYS) {
            void client.invalidateQueries({ queryKey: [key, id] });
          }
          void client.invalidateQueries({ queryKey: ['messages'] });
          structuralTimer = null;
        }, STRUCTURAL_INVALIDATE_DELAY_MS);
      }
    };

    eventTypes.forEach(type => source.addEventListener(type, receive as EventListener));
    source.onmessage = receive;
    source.onopen = () => {
      reconnectAttempt.current = 0;
      setConnected(true);
    };
    source.onerror = () => {
      setConnected(false);
      if (closedByEffect || reconnecting) return;
      reconnecting = true;
      source.close();
      // Refresh local session cookie + CSRF token so a 401/rotated session recovers SSE cleanly.
      void ensureSession(true).finally(() => {
        if (closedByEffect) return;
        const delay = sseReconnectDelayMs(reconnectAttempt.current);
        reconnectAttempt.current = Math.min(reconnectAttempt.current + 1, 10);
        reconnectTimer = setTimeout(() => {
          if (!closedByEffect) setStreamRevision(s => s + 1);
        }, delay);
      });
    };
    source.addEventListener('snapshot_required', () => {
      closedByEffect = true;
      source.close();
      void snapshot.refetch().then(result => {
        seq.current = result.data?.snapshot_seq || 0;
        reconnectAttempt.current = 0;
        setStreamRevision(s => s + 1);
      });
    });

    return () => {
      closedByEffect = true;
      source.close();
      clearDeltaQueue();
      if (structuralTimer) {
        clearTimeout(structuralTimer);
        structuralTimer = null;
      }
      if (reconnectTimer) {
        clearTimeout(reconnectTimer);
        reconnectTimer = null;
      }
    };
    // Snapshot updates are driven by the existing subscription, which keeps its server cursor.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [id, !!snapshot.data, history, streamRevision]);

  useEffect(() => {
    if (history && timeline.data?.length) setReplaySeq(timeline.data.at(-1)!.seq);
  }, [history, timeline.data]);

  useEffect(() => {
    if (!playing) return;
    const timer = setInterval(
      () =>
        setReplaySeq(s => {
          const next = timeline.data?.find(e => e.seq > s)?.seq;
          if (!next) {
            setPlaying(false);
            return s;
          }
          return next;
        }),
      600,
    );
    return () => clearInterval(timer);
  }, [playing, timeline.data]);

  const data = snapshot.data || EMPTY_OBJECT;
  const timelineData = timeline.data || EMPTY_ARRAY;
  const p = data.project || EMPTY_OBJECT;
  const c = control.data || EMPTY_OBJECT;
  const controlStopped = Boolean(c.stop_id || (c.stopped && c.state !== 'unknown'));
  const stopped = controlStopped || terminal(p.status) || p.status === 'terminating';
  const status = controlStopped && !terminal(p.status) ? 'terminating' : p.status;
  const selectedTime = history
    ? timelineData.filter(e => e.seq <= replaySeq).at(-1)?.occurred_at || p.created_at
    : undefined;
  const endAt =
    selectedTime ||
    p.completed_at ||
    p.terminated_at ||
    (terminal(p.status) ? p.stop_requested_at : undefined);
  const historyAsOf = history && endAt ? new Date(endAt).getTime() : undefined;

  const command = async (kind: string) => {
    setBusy(kind);
    setError(undefined);
    try {
      if (history && kind !== 'export') return;
      if (kind === 'terminate') {
        await write(`/api/research/${id}/terminate`, {});
      } else if (kind === 'export') {
        const r = await write(`/api/research/${id}/exports`, { kind: 'all' });
        const artifact = r.artifact_id || r.artifact?.artifact_id || r.artifact?.id;
        if (artifact) {
          setExportUrl(`/api/artifacts/${encodeURIComponent(artifact)}?download=true`);
        }
      } else {
        await write(`/api/research/${id}/commands`, { kind });
      }
      void client.invalidateQueries({ queryKey: ['snapshot', id] });
      void client.invalidateQueries({ queryKey: ['control', id] });
    } catch (e) {
      setError(e);
    } finally {
      setBusy('');
    }
  };

  const maxSeq = timelineData.at(-1)?.seq || data.snapshot_seq || 1;
  const replayEvents = useMemo(
    () =>
      (history ? timelineData.filter(e => e.seq <= replaySeq) : data.recent_events || []).filter(
        (e: Data) =>
          ![
            'agent.output_delta',
            'agent.stream_event',
            'agent.runtime_event',
            'message.started',
            'message.delta',
          ].includes(e.type),
      ),
    [history, timelineData, replaySeq, data.recent_events],
  );
  const evidenceAt = useMemo(
    () => (history ? projectHistory(data, timelineData, replaySeq) : data),
    [history, data, timelineData, replaySeq],
  );
  const replayLines: Data[] = evidenceAt.lines || EMPTY_ARRAY;

  const linePhase = (line: Data) => {
    if (line.phase === 'retry_wait' || line.phase === 'waiting_dependencies') {
      return label(line.phase);
    }
    const request = (evidenceAt.arbitrations || []).find(
      (req: Data) =>
        (activeArbitration(req) ||
          ['waiting_children', 'waiting_dependencies'].includes(req.resolution_status)) &&
        (req.line_id === line.line_id || req.scope_id?.startsWith(line.line_id + '/')),
    );
    return request ? arbitrationPhase(request) : label(line.phase);
  };

  const executionStopped = history
    ? evidenceAt.project?.status === 'terminated'
    : p.status === 'terminated' || Boolean(controlStopped && c.execution_stopped);

  return (
    <div className="workspace-page">
      <WorkspaceHeader
        researchId={id}
        project={p}
        status={history ? evidenceAt.project?.status : status}
        history={history}
        stopped={stopped}
        busy={busy}
        onCommand={kind => void command(kind)}
      />

      <div className="workspace-meta">
        <div>
          <Clock3 size={14} />
          <LiveDuration
            startedAt={p.started_at}
            deadlineAt={p.deadline_at}
            maxRuntimeSeconds={p.max_runtime_seconds}
            endAt={endAt}
          />
          <span className="muted time-note">暂停仍计时</span>
        </div>
        <div className="connection-state">
          <span className={`connection-dot ${!connected && !history ? 'off' : ''}`} />
          {history
            ? '历史回放 · 只读'
            : connected
              ? '实时观察已连接'
              : '观察连接已断开，后台可能仍在运行'}
        </div>
      </div>

      <ErrorNotice error={error} retry={() => setError(undefined)} />
      <ErrorNotice error={snapshot.error} retry={() => void snapshot.refetch()} />

      {exportUrl && (
        <div className="notice">
          导出已准备好。
          <a href={exportUrl} download className="text-button">
            下载完整研究记录 <ArrowDownToLine size={13} />
          </a>
        </div>
      )}

      {control.isError && (
        <div className="notice error">
          独立控制通道状态未确认。终止入口仍可重试；不能据此认定实验已经退出。
        </div>
      )}

      {controlStopped && (
        <div className="notice stop-progress" role="status">
          <strong>
            {(c.unfinished || []).length
              ? '正在终止 / 核验进程退出'
              : c.db_synced
                ? '执行已停止，停止记录已同步'
                : '执行已停止，记录待同步'}
          </strong>
          <span>
            {c.stop_journal_persisted === false
              ? '停止记录未持久化'
              : label(c.stop_reason || c.reason)}
          </span>
          {(c.unfinished || []).length > 0 && (
            <details>
              <summary>查看尚未退出的任务（{c.unfinished.length}）</summary>
              <pre>{JSON.stringify(c.unfinished, null, 2)}</pre>
            </details>
          )}
        </div>
      )}

      {!history && p.status === 'blocked' && !controlStopped && (
        <div className="notice">
          <span>
            {(p.blocked_reason ? label(p.blocked_reason) : undefined) ||
              (typeof p.error === 'object' ? p.error.message : p.error) ||
              '研究需要处理，请检查凭据、实验输入与运行环境。'}
          </span>
          <Link to="/settings/providers" className="text-button">
            模型设置 <ArrowUpRight size={12} />
          </Link>
          <button className="text-button" onClick={() => void command('rebind_credential')}>
            重绑凭据
          </button>
          <button className="text-button" onClick={() => void command('retry')}>
            重试阻塞任务
          </button>
        </div>
      )}

      {history && (
        <div className="replay-bar">
          <button
            className="button"
            onClick={() => {
              if (replaySeq >= maxSeq) setReplaySeq(0);
              setPlaying(!playing);
            }}
          >
            {playing ? <Pause size={14} /> : <Play size={14} />}
            回放
          </button>
          <label className="sr-only" htmlFor="replay">
            回放事件序号
          </label>
          <input
            id="replay"
            type="range"
            min="0"
            max={maxSeq}
            value={replaySeq}
            onChange={e => {
              setPlaying(false);
              setReplaySeq(Number(e.target.value));
            }}
          />
          <span className="mono">
            {replaySeq} / {maxSeq}
          </span>
          <Link to={`/research/${id}`} className="text-button">
            返回实时工作台
          </Link>
        </div>
      )}

      <div className="workspace-tabs">
        <div className="tabs">
          {WORKSPACE_TABS.map(([key, title, Icon]) => (
            <button
              key={key}
              className={tab === key ? 'active' : ''}
              onClick={() => setTab(key)}
            >
              <Icon size={14} />
              {title}
            </button>
          ))}
        </div>
        {!history && (
          <Link to={`/research/${id}/history`} className="history-link">
            <History size={14} />
            历史回放
          </Link>
        )}
      </div>

      <div className="mobile-pane-switch">
        <button
          className={mobilePane === 'graph' ? 'active' : ''}
          onClick={() => setMobilePane('graph')}
        >
          <Workflow size={14} />
          研究视图
        </button>
        <button
          className={mobilePane === 'chat' ? 'active' : ''}
          onClick={() => setMobilePane('chat')}
        >
          <MessageSquare size={14} />
          交流记录
        </button>
      </div>

      <WorkspacePanels mobilePane={mobilePane}>
        <div className="research-main">
          {tab === 'organization' ? (
            <>
              <ResearchGraph
                researchId={id}
                executionStopped={executionStopped}
                topology={evidenceAt.topology || {}}
                arbitrations={evidenceAt.arbitrations || []}
                lines={replayLines}
                agents={evidenceAt.agents || []}
                watchdogEvents={evidenceAt.watchdog_events || []}
                onChoose={() => setMobilePane('chat')}
              />
              <div className="line-strip">
                {replayLines.map((l: Data) => (
                  <div key={l.line_id}>
                    <span>{l.title || l.line_id}</span>
                    <strong>{executionStopped ? label('stopped') : linePhase(l)}</strong>
                    <small>
                      方向 {l.direction_epoch} · Verify {l.completed_verify_rounds || 0} /{' '}
                      {l.k || p.config_snapshot?.team?.k || 3}
                    </small>
                  </div>
                ))}
              </div>
            </>
          ) : tab === 'evidence' ? (
            <Evidence snapshot={evidenceAt} />
          ) : tab === 'memory' ? (
            <Memory researchId={id} asOf={historyAsOf} />
          ) : (
            <Reports reports={evidenceAt.reports || []} />
          )}

          <section className="activity-panel">
            <div className="section-heading">
              <h2>{history ? '回放事件' : '最近活动'}</h2>
              <span className="muted small">
                {history ? replayEvents.length : data.activity_event_count || 0} 项关键活动
              </span>
            </div>
            <div className="activity-list">
              {replayEvents.length ? (
                [...replayEvents]
                  .reverse()
                  .slice(0, history ? 100 : 5)
                  .map((e: Data) => (
                    <div key={e.event_id}>
                      <time>
                        {e.occurred_at
                          ? new Date(e.occurred_at).toLocaleTimeString('zh-CN', { hour12: false })
                          : ''}
                      </time>
                      <span>
                        {eventLabel(e.type, e.payload)}
                        <small>{e.agent_id || e.line_id || e.payload?.message || ''}</small>
                      </span>
                      <span className="mono">#{e.seq}</span>
                    </div>
                  ))
              ) : (
                <Empty title="等待研究活动">工作流状态与实验事件在持久化后显示。</Empty>
              )}
            </div>
          </section>
        </div>

        <Chat researchId={id} snapshot={evidenceAt} replaySeq={history ? replaySeq : undefined} />
      </WorkspacePanels>
    </div>
  );
}
