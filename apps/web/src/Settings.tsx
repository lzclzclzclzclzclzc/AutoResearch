import { useEffect, useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { Check, Cpu, HardDrive, Loader2, RefreshCw } from 'lucide-react';
import { api, items, label, write } from './api';
import type { Data } from './api';
import { Empty, ErrorNotice } from './App';
import ProviderCard from './components/ProviderCard';
import { TeamFields, TeamPreview, defaults } from './NewResearch';

export default function Settings() {
  const { section } = useParams();
  const heading =
    section === 'team' ? '研究团队' : section === 'providers' ? '模型与凭据' : '计算资源';
  const subtitle =
    section === 'team'
      ? '设置研究协作方式。配置会在创建研究时冻结。'
      : section === 'providers'
        ? '连接 DeepSeek，让每个角色使用完整的研究运行环境。'
        : '查看本机环境与实际占用，正式实验由全局 Organizer 安排。';

  return (
    <div className="page settings-page">
      <div className="page-title">
        <div>
          <h1>{heading}</h1>
          <p>{subtitle}</p>
        </div>
      </div>

      <nav className="tabs settings-tabs">
        <Link className={section === 'team' ? 'active' : ''} to="/settings/team">
          团队配置
        </Link>
        <Link className={section === 'providers' ? 'active' : ''} to="/settings/providers">
          模型与凭据
        </Link>
        <Link className={section === 'resources' ? 'active' : ''} to="/settings/resources">
          本机资源
        </Link>
      </nav>

      {section === 'team' ? (
        <TeamSettings />
      ) : section === 'providers' ? (
        <ProviderCard />
      ) : (
        <Resources />
      )}
    </div>
  );
}

function TeamSettings() {
  const q = useQuery({ queryKey: ['team'], queryFn: () => api('/api/settings/team') });
  const client = useQueryClient();
  const [team, setTeam] = useState<Data>(defaults);
  const [saving, setSaving] = useState(false);
  const [saved, setSaved] = useState(false);
  const [error, setError] = useState<unknown>();

  useEffect(() => {
    if (q.data) setTeam({ ...defaults, ...(q.data.team || q.data) });
  }, [q.data]);

  const save = async () => {
    setSaving(true);
    setError(undefined);
    setSaved(false);
    try {
      const payload = Object.fromEntries(
        [...Object.keys(defaults), 'version']
          .filter(k => team[k] !== undefined)
          .map(k => [k, team[k]]),
      );
      await write('/api/settings/team', payload, 'PUT');
      setSaved(true);
      await client.invalidateQueries({ queryKey: ['team'] });
    } catch (e) {
      setError(e);
    } finally {
      setSaving(false);
    }
  };

  return (
    <>
      <ErrorNotice error={error || q.error} retry={() => void q.refetch()} />
      <div className="settings-row">
        <div className="settings-description">
          <h2>团队规模与汇报</h2>
          <p>
            每条研究线都有固定的探索组、审查组、实现者与验证者。Boss、Organizer 和 Paper
            负责全局协调，Watch Dog 定时检查停滞并记录修复。
          </p>
          <TeamPreview team={team} />
        </div>

        <div className="settings-panel">
          <TeamFields
            value={team}
            onChange={value => {
              setTeam(value);
              setSaved(false);
            }}
          />
          <div className="form-footer">
            {saved && (
              <span className="saved">
                <Check size={14} />
                已保存，适用于新研究
              </span>
            )}
            <button
              className="button primary"
              disabled={saving || q.isPending}
              onClick={() => void save()}
            >
              {saving ? <Loader2 size={14} className="spin" /> : null}
              保存配置
            </button>
          </div>
        </div>
      </div>
    </>
  );
}

function Resources() {
  const q = useQuery({
    queryKey: ['resources'],
    queryFn: () => api('/api/resources'),
    refetchInterval: 5000,
  });
  const data = { ...(q.data || {}), ...(q.data?.capacity || {}) };
  const cpu = data.cpu || {};
  const memory = data.memory || {};
  const gb = (v: number) => (v ? `${(v / 1024 ** 3).toFixed(1)} GB` : '—');
  const allocations = items(data.allocations || []).filter(a =>
    ['queued', 'granted', 'starting', 'running', 'reconciling', 'stopping', 'releasing'].includes(
      a.state || a.status,
    ),
  );
  const environmentEntries = Object.entries(
    data.environment || {
      进程管理: data.process_backend,
      磁盘可用: gb(data.disk_free_bytes),
      Runner: data.available ? '已连接' : '不可用',
    },
  ).filter(([, v]) => v !== undefined);

  return (
    <>
      <ErrorNotice error={q.error} retry={() => void q.refetch()} />
      {data.available === false && (
        <div className="notice">{data.message || 'Runner 未连接，实验启动门禁关闭。'}</div>
      )}

      <div className="section-heading">
        <h2>机器环境</h2>
        <button className="button" onClick={() => void q.refetch()}>
          <RefreshCw size={14} />
          刷新
        </button>
      </div>

      <div className="resource-summary">
        <div>
          <span>
            <Cpu size={16} />
            CPU
          </span>
          <strong>
            {cpu.logical_count || cpu.count || data.cpu_count || data.cpu_cores || '—'}{' '}
            <small>逻辑核心</small>
          </strong>
          <p>{cpu.model || data.platform || '本机处理器'}</p>
        </div>

        <div>
          <span>
            <HardDrive size={16} />
            内存
          </span>
          <strong>{gb(memory.total_bytes || memory.total || data.memory_total_bytes)}</strong>
          <p>可用 {gb(memory.available_bytes || memory.available || data.memory_available_bytes)}</p>
        </div>

        <div>
          <span>GPU</span>
          <strong>
            {(data.gpus || data.gpu || []).length} <small>个设备</small>
          </strong>
          <p>
            {(data.gpus || []).map((g: Data) => g.name).join('、') ||
              '未发现 GPU，可执行 CPU 实验'}
          </p>
        </div>
      </div>

      <section className="section">
        <h2>环境检查</h2>
        <dl className="detail-list">
          {environmentEntries.map(([k, v]) => (
            <div key={k}>
              <dt>{k}</dt>
              <dd>{typeof v === 'object' ? JSON.stringify(v) : String(v)}</dd>
            </div>
          ))}
        </dl>
      </section>

      <section className="section">
        <h2>
          当前资源安排 <span className="count">{allocations.length}</span>
        </h2>
        {allocations.length ? (
          <div className="record-list">
            {allocations.map((a: Data) => (
              <div key={a.id || a.allocation_id}>
                <span className="mono">{a.run_id || a.allocation_id || a.id}</span>
                <span>{label(a.status || a.state)}</span>
                <span>{a.cpu_cores || a.resources?.cpu_cores || 1} CPU</span>
              </div>
            ))}
          </div>
        ) : (
          <Empty title="当前没有资源分配">
            实验申请通过后返回原 Implementation，资源在确认进程退出后释放。
          </Empty>
        )}
      </section>
    </>
  );
}
