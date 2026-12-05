import { useEffect, useState } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { Loader2, RefreshCw, ShieldCheck, Trash2 } from 'lucide-react';
import { api, items, write } from '../api';
import type { Data } from '../api';
import { ErrorNotice } from '../App';

export default function ProviderCard() {
  const q = useQuery({
    queryKey: ['providers'],
    queryFn: () => api('/api/settings/providers'),
  });
  const client = useQueryClient();
  const [data, setData] = useState<Data>({
    id: 'deepseek-default',
    name: 'DeepSeek',
    model: 'deepseek-flash',
    base_url: 'https://api.deepseek.com/anthropic',
  });
  const [key, setKey] = useState('');
  const [error, setError] = useState<unknown>();
  const [feedback, setFeedback] = useState('');
  const [busy, setBusy] = useState('');
  const [deleting, setDeleting] = useState(false);

  useEffect(() => {
    if (q.data && items(q.data)[0]) setData(items(q.data)[0]);
  }, [q.data]);

  const action = async (kind: string) => {
    setBusy(kind);
    setError(undefined);
    setFeedback('');
    try {
      const id = data.provider_config_id || data.provider_id || data.id || 'deepseek-default';
      if (kind === 'save') {
        await write(
          `/api/settings/providers/${id}`,
          {
            name: data.name || 'DeepSeek',
            display_name: data.display_name || 'DeepSeek V4.1 Flash',
            model: data.model,
            base_url: data.base_url,
            version: data.version,
            ...(key ? { api_key: key } : {}),
          },
          'PUT',
        );
        setKey('');
        setFeedback('模型配置已保存');
      } else if (kind === 'test') {
        const r = await write(`/api/settings/providers/${id}/test`, {});
        setFeedback(r.message || (r.ok || r.success ? '连接测试通过' : JSON.stringify(r)));
      } else {
        await api(`/api/settings/providers/${id}/credential`, { method: 'DELETE' });
        setDeleting(false);
        setFeedback('凭据已删除，后续模型任务将等待新凭据');
      }
      await client.invalidateQueries({ queryKey: ['providers'] });
    } catch (e) {
      setError(e);
    } finally {
      setBusy('');
    }
  };

  return (
    <>
      <ErrorNotice error={error || q.error} retry={() => void q.refetch()} />

      <div className="settings-row">
        <div className="settings-description">
          <h2>DeepSeek 模型</h2>
          <p>
            全部角色默认使用 DeepSeek V4.1 Flash。请求使用实际模型
            ID，运行记录保留提供方返回的模型信息。
          </p>
          <div className="security-note">
            <ShieldCheck size={19} />
            <span>
              API Key 经 Windows DPAPI 加密保存。浏览器只接收掩码；研究配置、会话与导出均不包含密钥。
            </span>
          </div>
        </div>

        <div className="settings-panel">
          <div className="field">
            <label htmlFor="provider-url">API 地址</label>
            <input
              id="provider-url"
              value={data.base_url || ''}
              onChange={e => setData({ ...data, base_url: e.target.value })}
            />
            <small>
              官方地址为 https://api.deepseek.com/anthropic；AutoDL 可填
              https://www.autodl.art/api/v1，保存时自动适配。其他服务需支持 Messages 接口。
            </small>
          </div>

          <div className="field">
            <label htmlFor="model">模型 ID</label>
            <input
              id="model"
              value={data.model || 'deepseek-flash'}
              onChange={e => setData({ ...data, model: e.target.value })}
            />
          </div>

          <div className="field">
            <label htmlFor="api-key">
              API Key{' '}
              <span className="field-hint">
                {data.credential_mask || data.masked_key || data.credential?.mask || '尚未配置'}
              </span>
            </label>
            <input
              id="api-key"
              type="password"
              autoComplete="new-password"
              value={key}
              onChange={e => setKey(e.target.value)}
              placeholder="输入新密钥；留空保留已有凭据"
            />
            <small>保存后清空输入框，密钥不写入浏览器持久存储。</small>
          </div>

          <ErrorNotice error={error} />
          {feedback && (
            <div className="notice" role="status">
              {feedback}
            </div>
          )}

          <div className="form-footer">
            <button
              className="button"
              disabled={!!busy}
              onClick={() => void action('test')}
            >
              {busy === 'test' ? (
                <Loader2 size={14} className="spin" />
              ) : (
                <RefreshCw size={14} />
              )}
              测试已保存的连接
            </button>
            <button
              className="button primary"
              disabled={!!busy || !data.model}
              onClick={() => void action('save')}
            >
              {busy === 'save' && <Loader2 size={14} className="spin" />}
              保存配置
            </button>
          </div>
        </div>
      </div>

      <div className="settings-row">
        <div className="settings-description">
          <h2>删除凭据</h2>
          <p>删除后，使用此凭据的新任务会阻塞。进行中的研究可显式绑定新的凭据版本。</p>
        </div>

        <div className="settings-panel">
          {deleting ? (
            <>
              <p>删除 DeepSeek 的本机凭据？</p>
              <div className="form-footer">
                <button className="button" onClick={() => setDeleting(false)}>
                  取消
                </button>
                <button
                  className="button danger-text"
                  disabled={!!busy}
                  onClick={() => void action('delete')}
                >
                  确认删除凭据
                </button>
              </div>
            </>
          ) : (
            <button className="button danger-text" onClick={() => setDeleting(true)}>
              <Trash2 size={14} />
              删除已保存的密钥
            </button>
          )}
        </div>
      </div>
    </>
  );
}
