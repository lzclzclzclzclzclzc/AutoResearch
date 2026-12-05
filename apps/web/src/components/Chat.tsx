import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useInfiniteQuery, useQuery } from '@tanstack/react-query';
import { useVirtualizer } from '@tanstack/react-virtual';
import { ArrowDown, ChevronLeft, MessageSquare, Search } from 'lucide-react';
import { api, items, label, time } from '../api';
import type { Data } from '../api';
import { Empty, ErrorNotice } from '../App';
import { deduplicateGodMessages, godMessageValidation } from '../arbitrations';
import { conversationId, selectedConversation, sortConversations } from '../conversations';
import type { ConversationSelection } from '../conversations';
import { voteSearchText } from '../votes';
import ArbitrationDetails from './ArbitrationDetails';
import ChatMessageItem, { MessageContent } from './ChatMessageItem';
import { Markdown } from './Markdown';
import { useGraphView } from './ResearchGraph';
import { toolSearchText } from './ToolCall';
import WatchdogDetails from './WatchdogDetails';

export { Markdown };

export default function Chat({
  researchId,
  snapshot,
  replaySeq,
}: {
  researchId: string;
  snapshot: Data;
  replaySeq?: number;
}) {
  const selected = useGraphView(s => s.selected);
  const kind = useGraphView(s => s.selectionKind);
  const select = useGraphView(s => s.select);
  const [conversation, setConversation] = useState<ConversationSelection>(null);
  const [search, setSearch] = useState('');
  const [external, setExternal] = useState(true);
  const [tab, setTab] = useState('chat');
  const [direction, setDirection] = useState('all');
  const [cycle, setCycle] = useState('all');
  const [unseen, setUnseen] = useState(false);
  const [query, setQuery] = useState('');
  const [reference, setReference] = useState<Data | null>(null);
  const [referenceError, setReferenceError] = useState<Error | null>(null);
  const referenceRequest = useRef(0);
  const conversationJump = useRef<string | null>(null);
  const viewport = useRef<HTMLDivElement>(null);
  const atBottom = useRef(true);
  const prevNewest = useRef('');
  const prevBodyLength = useRef(0);

  const isGroup = Boolean(
    snapshot.topology?.nodes?.find((n: Data) => n.id === selected)?.data?.member_count,
  );
  const selectionScope = JSON.stringify([researchId, kind, selected]);
  const chooseConversation = (id: string) => setConversation({ scope: selectionScope, id });

  const conversations = useQuery({
    queryKey: ['conversations', researchId, selected, kind, replaySeq],
    queryFn: () => {
      const filters = new URLSearchParams();
      if (selected && kind === 'node') filters.set(isGroup ? 'group_id' : 'agent_id', selected);
      if (replaySeq !== undefined) filters.set('at_seq', String(replaySeq));
      return api(`/api/research/${researchId}/conversations?${filters}`);
    },
  });

  const all = items(conversations.data);
  const relevant = sortConversations(all);

  useEffect(() => {
    setConversation(
      conversationJump.current ? { scope: selectionScope, id: conversationJump.current } : null,
    );
    conversationJump.current = null;
    setSearch('');
    setTab('chat');
    setCycle('all');
    setDirection('all');
  }, [selected, kind, researchId]);

  useEffect(() => {
    if (
      conversations.isSuccess &&
      conversation?.scope === selectionScope &&
      !relevant.some(item => conversationId(item) === conversation.id)
    ) {
      setConversation(null);
    }
  }, [conversations.isSuccess, conversations.data, conversation, selectionScope]);

  useEffect(() => {
    const timer = setTimeout(() => setQuery(search), 200);
    return () => clearTimeout(timer);
  }, [search]);

  const current = selectedConversation(relevant, conversation, selectionScope);
  const currentId = current?.conversation_id || current?.id;

  useEffect(() => {
    atBottom.current = true;
    prevNewest.current = '';
    prevBodyLength.current = 0;
    setUnseen(false);
  }, [currentId]);

  useEffect(() => {
    referenceRequest.current++;
    setReference(null);
    setReferenceError(null);
  }, [selected, kind, researchId, replaySeq, currentId]);

  const atSeqQuery = replaySeq !== undefined ? `&at_seq=${replaySeq}` : '';

  const edgeMessages = useInfiniteQuery({
    queryKey: ['edge-messages', researchId, selected, query, replaySeq],
    initialPageParam: undefined as string | undefined,
    queryFn: ({ pageParam }) =>
      api(
        `/api/research/${researchId}/edges/${encodeURIComponent(selected!)}/messages?limit=100&q=${encodeURIComponent(query)}${atSeqQuery}${pageParam ? `&before=${pageParam}` : ''}`,
      ),
    getNextPageParam: last => last.next_cursor || undefined,
    enabled: kind === 'edge' && !!selected,
  });

  const messages = useInfiniteQuery({
    queryKey: ['messages', currentId, query, replaySeq],
    initialPageParam: undefined as string | undefined,
    queryFn: ({ pageParam }) =>
      api(
        `/api/conversations/${encodeURIComponent(currentId)}/messages?limit=50&q=${encodeURIComponent(query)}${atSeqQuery}${pageParam ? `&before=${encodeURIComponent(pageParam)}` : ''}`,
      ),
    getNextPageParam: last => last.next_cursor || undefined,
    enabled: !!currentId && kind !== 'edge',
  });

  const tools = useInfiniteQuery({
    queryKey: ['tool-calls', researchId, currentId, query, replaySeq],
    initialPageParam: undefined as string | undefined,
    queryFn: ({ pageParam }) =>
      api(
        `/api/research/${researchId}/tool-calls?conversation_id=${encodeURIComponent(currentId)}&limit=50&q=${encodeURIComponent(query)}${atSeqQuery}${pageParam ? `&before=${encodeURIComponent(pageParam)}` : ''}`,
      ),
    getNextPageParam: last => last.next_cursor || undefined,
    enabled: !!currentId && kind !== 'edge',
  });

  const executions = useQuery({
    queryKey: ['agent-executions', researchId, selected],
    queryFn: () =>
      api(`/api/research/${researchId}/agents/${encodeURIComponent(selected!)}/executions`),
    enabled: !!selected && kind === 'node',
  });

  const traceItems: Data[] = useMemo(
    () =>
      selected
        ? [
            ...new Map(
              [
                ...(snapshot.executions || []).filter(
                  (x: Data) => x.agent_id === selected || x.agent_id?.startsWith(selected + '/'),
                ),
                ...(replaySeq === undefined ? items(executions.data) : []),
              ].map((x: Data) => [x.execution_id || x.id, x]),
            ).values(),
          ]
        : snapshot.executions || [],
    [selected, snapshot.executions, replaySeq, executions.data],
  );

  const raw = useMemo(
    () =>
      kind === 'edge'
        ? edgeMessages.data?.pages.flatMap(p => items(p)) || []
        : [
            ...(messages.data?.pages.flatMap(p => items(p)) || []),
            ...(tools.data?.pages.flatMap(p => items(p)) || []),
          ],
    [kind, edgeMessages.data, messages.data, tools.data],
  );

  const historyQuery = kind === 'edge' ? edgeMessages : messages;
  const cycles = [...new Set(raw.map(m => m.cycle_id).filter(Boolean))];

  const visible = useMemo(
    () =>
      deduplicateGodMessages([...new Map(raw.map(m => [m.message_id, m])).values()])
        .map(message =>
          godMessageValidation(message, snapshot.arbitrations || [], traceItems),
        )
        .filter(m => {
          const sender = m.sender?.id || m.authored_by_agent_id || '';
          const within = (value: string) =>
            value === selected || value.startsWith(`${selected}/`);
          const inGroup =
            !selected ||
            (within(sender) && (m.recipients || []).every((r: Data) => within(r.id)));
          const side = selected?.split('->');
          return (
            (!search ||
              (m.kind === 'tool_call' ? toolSearchText(m) : voteSearchText(m))
                .toLowerCase()
                .includes(search.toLowerCase())) &&
            (external || inGroup) &&
            (cycle === 'all' || m.cycle_id === cycle) &&
            (direction === 'all' ||
              !side ||
              (direction === 'forward'
                ? sender.startsWith(side[0])
                : sender.startsWith(side[1]))) &&
            (replaySeq === undefined || Number(m.event_seq || m.seq || 0) <= replaySeq)
          );
        })
        .sort(
          (a, b) =>
            (a.event_seq || a.seq || 0) - (b.event_seq || b.seq || 0) ||
            String(a.created_at).localeCompare(String(b.created_at)),
        ),
    [
      raw,
      search,
      selected,
      external,
      cycle,
      direction,
      replaySeq,
      snapshot.arbitrations,
      traceItems,
    ],
  );

  const virtual = useVirtualizer({
    count: visible.length,
    getScrollElement: () => viewport.current,
    estimateSize: () => 160,
    overscan: 4,
    getItemKey: i => visible[i]?.message_id || i,
  });

  const visibleRef = useRef(visible);
  visibleRef.current = visible;
  const virtualRef = useRef(virtual);
  virtualRef.current = virtual;

  const showReference = useCallback(
    async (messageId: string) => {
      const request = ++referenceRequest.current;
      setReferenceError(null);
      setReference(null);
      const index = visibleRef.current.findIndex(message => message.message_id === messageId);
      if (index >= 0) {
        atBottom.current = false;
        virtualRef.current.scrollToIndex(index, { align: 'start' });
        return;
      }
      try {
        const message = await api(
          `/api/research/${researchId}/messages/${encodeURIComponent(messageId)}${replaySeq !== undefined ? `?at_seq=${replaySeq}` : ''}`,
        );
        if (request === referenceRequest.current) setReference(message);
      } catch (error) {
        if (request === referenceRequest.current) setReferenceError(error as Error);
      }
    },
    [researchId, replaySeq],
  );

  const handleSelect = useCallback((target: string) => select(target), [select]);
  const handleShowReference = useCallback(
    (messageId: string) => {
      void showReference(messageId);
    },
    [showReference],
  );
  const handleJumpArbitration = useCallback(
    (arbitrationId: string) => {
      conversationJump.current = `${researchId}:god:${arbitrationId}`;
      select('god');
    },
    [researchId, select],
  );

  const newest = visible.at(-1)?.message_id || '';
  const newestLength =
    (visible.at(-1)?.content_markdown?.length || 0) + (visible.at(-1)?.latest_event_seq || 0);

  useEffect(() => {
    if (newest && (newest !== prevNewest.current || newestLength !== prevBodyLength.current)) {
      if (atBottom.current) {
        requestAnimationFrame(() =>
          virtual.scrollToIndex(Math.max(0, visible.length - 1), { align: 'end' }),
        );
      } else {
        setUnseen(true);
      }
    }
    prevNewest.current = newest;
    prevBodyLength.current = newestLength;
  }, [newest, newestLength, visible.length, virtual]);

  const title = selected
    ? snapshot.topology?.nodes?.find((n: Data) => n.id === selected)?.data?.label ||
      (kind === 'edge' ? '连线交接' : selected)
    : '团队交流';

  const handleRetry = () => {
    void conversations.refetch();
    if (kind === 'edge') {
      void edgeMessages.refetch();
    } else if (currentId) {
      void messages.refetch();
      void tools.refetch();
    }
  };

  return (
    <section className="chat-pane" id="team-chat">
      <div className="chat-title">
        <div>
          <MessageSquare size={16} />
          <h2>{title}</h2>
        </div>
        {selected && (
          <button className="text-button" onClick={() => select(null)}>
            <ChevronLeft size={12} />
            全部
          </button>
        )}
      </div>

      <div className="tabs chat-tabs">
        <button className={tab === 'chat' ? 'active' : ''} onClick={() => setTab('chat')}>
          交流记录
        </button>
        <button className={tab === 'trace' ? 'active' : ''} onClick={() => setTab('trace')}>
          执行轨迹
        </button>
        {selected === 'watchdog' && (
          <button
            className={tab === 'watchdog' ? 'active' : ''}
            onClick={() => setTab('watchdog')}
          >
            诊断与修复
          </button>
        )}
        {selected === 'god' && (
          <button
            className={tab === 'arbitration' ? 'active' : ''}
            onClick={() => setTab('arbitration')}
          >
            仲裁详情
          </button>
        )}
      </div>

      {tab === 'chat' ? (
        <>
          <div className="chat-filters">
            {kind !== 'edge' && relevant.length > 0 && (
              <select
                aria-label="选择会话"
                value={currentId || ''}
                onChange={e => chooseConversation(e.target.value)}
              >
                {relevant.map(c => (
                  <option
                    key={c.conversation_id || c.id}
                    value={c.conversation_id || c.id}
                  >
                    {c.summary || c.title || c.conversation_id}
                  </option>
                ))}
              </select>
            )}
            <div className="search">
              <Search size={13} />
              <input
                aria-label="搜索完整会话"
                placeholder="搜索完整会话"
                value={search}
                onChange={e => setSearch(e.target.value)}
              />
            </div>
            {selected && isGroup && kind === 'node' && (
              <label className="checkbox">
                <input
                  type="checkbox"
                  checked={external}
                  onChange={e => setExternal(e.target.checked)}
                />
                含对外交流
              </label>
            )}
            {kind === 'edge' && (
              <select
                aria-label="消息方向"
                value={direction}
                onChange={e => setDirection(e.target.value)}
              >
                <option value="all">全部方向</option>
                <option value="forward">正向</option>
                <option value="reverse">反向</option>
              </select>
            )}
            {cycles.length > 1 && (
              <select
                aria-label="研究周期"
                value={cycle}
                onChange={e => setCycle(e.target.value)}
              >
                <option value="all">全部周期</option>
                {cycles.map(c => (
                  <option key={c} value={c}>
                    {c}
                  </option>
                ))}
              </select>
            )}
          </div>

          <ErrorNotice
            error={conversations.error || messages.error || edgeMessages.error || tools.error}
            retry={handleRetry}
          />
          <ErrorNotice error={referenceError} />

          {reference && (
            <aside className="reference-preview" aria-label="引用原文">
              <div>
                <strong>引用原文</strong>
                <button className="text-button" onClick={() => setReference(null)}>
                  关闭
                </button>
              </div>
              <p className="small muted">
                {reference.sender?.id} · {time(reference.created_at)}
              </p>
              <MessageContent message={reference} />
            </aside>
          )}

          {(historyQuery.hasNextPage || (kind !== 'edge' && tools.hasNextPage)) && (
            <button
              className="load-more"
              onClick={() => {
                if (historyQuery.hasNextPage) void historyQuery.fetchNextPage();
                if (kind !== 'edge' && tools.hasNextPage) void tools.fetchNextPage();
              }}
              disabled={historyQuery.isFetchingNextPage || tools.isFetchingNextPage}
            >
              {historyQuery.isFetchingNextPage || tools.isFetchingNextPage
                ? '读取中…'
                : '加载更早的记录'}
            </button>
          )}

          <div
            className="message-viewport"
            ref={viewport}
            onScroll={e => {
              const el = e.currentTarget;
              atBottom.current = el.scrollHeight - el.scrollTop - el.clientHeight < 80;
              if (atBottom.current) setUnseen(false);
            }}
          >
            {visible.length ? (
              <div style={{ height: virtual.getTotalSize(), position: 'relative' }}>
                {virtual.getVirtualItems().map(v => {
                  const m = visible[v.index];
                  const previous = visible[v.index - 1];
                  return (
                    <div
                      key={m.message_id}
                      ref={virtual.measureElement}
                      data-index={v.index}
                      style={{
                        position: 'absolute',
                        left: 0,
                        top: 0,
                        width: '100%',
                        transform: `translateY(${v.start}px)`,
                      }}
                    >
                      <ChatMessageItem
                        message={m}
                        previousMessage={previous}
                        selected={selected}
                        onSelect={handleSelect}
                        onShowReference={handleShowReference}
                        onJumpArbitration={handleJumpArbitration}
                      />
                    </div>
                  );
                })}
              </div>
            ) : (
              <Empty
                title={
                  currentId && (messages.isPending || (kind !== 'edge' && tools.isPending))
                    ? '正在读取交流记录…'
                    : search
                      ? '没有匹配的记录'
                      : '还没有交流记录'
                }
              >
                这里展示 Agent 实际发送的消息、工具调用与交接。
              </Empty>
            )}
          </div>

          {unseen && (
            <button
              className="new-message"
              onClick={() => {
                virtual.scrollToIndex(visible.length - 1, { align: 'end' });
                atBottom.current = true;
                setUnseen(false);
              }}
            >
              <ArrowDown size={13} />
              有新消息
            </button>
          )}

          <div className="chat-foot">
            {visible.length} 条已加载记录 <span>按原始记录展示</span>
          </div>
        </>
      ) : tab === 'watchdog' ? (
        <WatchdogDetails
          events={snapshot.watchdog_events || []}
          actions={snapshot.watchdog_actions || []}
          choose={id => {
            chooseConversation(id);
            setTab('chat');
          }}
        />
      ) : tab === 'arbitration' ? (
        <ArbitrationDetails
          researchId={researchId}
          requests={snapshot.arbitrations || []}
          conversationId={currentId}
          replaySeq={replaySeq}
          choose={chooseConversation}
        />
      ) : (
        <div className="trace-scroll">
          {traceItems.length ? (
            traceItems.map((x: Data) => (
              <details className="trace" key={x.execution_id || x.id}>
                <summary>
                  <span>{x.agent_id || x.id}</span>
                  <span>{label(x)}</span>
                </summary>
                <p className="small muted">
                  {time(x.started_at)} · attempt {x.attempt || 1}
                </p>
                <pre>{JSON.stringify(x, null, 2)}</pre>
              </details>
            ))
          ) : (
            <Empty title="尚无执行轨迹">
              选择成员可查看其任务、工具调用与实际模型使用记录。
            </Empty>
          )}
        </div>
      )}
    </section>
  );
}
