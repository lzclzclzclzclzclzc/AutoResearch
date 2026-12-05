import { useEffect, useState } from 'react';
import { ArrowDownToLine, ArrowLeft, Pause, Play, Square } from 'lucide-react';
import { Link } from 'react-router-dom';
import { duration } from '../api';
import type { Data } from '../api';
import { Status } from '../App';

export function LiveDuration({
  startedAt,
  deadlineAt,
  maxRuntimeSeconds,
  endAt,
}: {
  startedAt?: string;
  deadlineAt?: string;
  maxRuntimeSeconds?: number;
  endAt?: string;
}) {
  const [now, setNow] = useState(() => Date.now());
  const isLive = !endAt && Boolean(startedAt || deadlineAt);

  useEffect(() => {
    if (!isLive) return;
    setNow(Date.now());
    const timer = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(timer);
  }, [isLive]);

  const asOf = endAt ? new Date(endAt).getTime() : now;
  const remaining = deadlineAt
    ? (new Date(deadlineAt).getTime() - asOf) / 1000
    : maxRuntimeSeconds || 0;
  const elapsed = startedAt
    ? Math.max(0, (asOf - new Date(startedAt).getTime()) / 1000)
    : 0;

  return (
    <>
      <span>
        已用 <b className="mono">{duration(elapsed)}</b>
      </span>
      <span>
        剩余 <b className="mono">{duration(remaining)}</b>
      </span>
    </>
  );
}

export default function WorkspaceHeader({
  researchId,
  project,
  status,
  history,
  stopped,
  busy,
  onCommand,
}: {
  researchId: string;
  project: Data;
  status?: string;
  history: boolean;
  stopped: boolean;
  busy: string;
  onCommand: (kind: string) => void;
}) {
  const isPausedOrPausing = project.status === 'paused' || project.status === 'pausing';

  return (
    <header className="workspace-header">
      <div className="workspace-title">
        <Link to="/" className="icon-button" aria-label="返回全部研究">
          <ArrowLeft size={17} />
        </Link>
        <div>
          <h1>{project.title || project.topic || '研究工作台'}</h1>
          <div className="workspace-sub">
            <Status value={status} />
            <span className="mono">{researchId.slice(-12)}</span>
            {project.mode === 'demo' && (
              <span className="demo-tag">演示模式 · 预设 Agent 回应</span>
            )}
          </div>
        </div>
      </div>

      <div className="workspace-actions">
        <button
          className="button"
          onClick={() => onCommand('export')}
          disabled={busy === 'export'}
        >
          <ArrowDownToLine size={14} />
          <span>导出</span>
        </button>

        {!history && !stopped && (
          <button
            className="button"
            onClick={() => onCommand(isPausedOrPausing ? 'resume' : 'pause')}
            disabled={!!busy}
          >
            {project.status === 'paused' ? <Play size={14} /> : <Pause size={14} />}
            <span>{isPausedOrPausing ? '恢复' : '暂停新增工作'}</span>
          </button>
        )}

        {!history && (
          <button
            className="button stop-button"
            onClick={() => onCommand('terminate')}
            disabled={busy === 'terminate'}
          >
            <Square size={13} />
            立即终止
            <span className="stop-explanation">（含运行中的实验）</span>
          </button>
        )}
      </div>
    </header>
  );
}
