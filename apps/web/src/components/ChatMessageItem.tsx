import { memo } from 'react';
import { ArrowUpRight } from 'lucide-react';
import type { Data } from '../api';
import { godValidationLabels } from '../arbitrations';
import { discussionVote, nextStepLabel } from '../votes';
import DiscussionVote from './DiscussionVote';
import { Markdown } from './Markdown';
import ToolCall from './ToolCall';

const renderMarkdown = (content: string) => <Markdown content={content} />;

export function MessageContent({ message }: { message: Data }) {
  const vote = discussionVote(message);
  if (vote) {
    return (
      <>
        <DiscussionVote vote={vote} markdown={renderMarkdown} />
        {message.received_after_stop && (
          <p className="message-provenance">停止后收到，已保留记录，未执行交接。</p>
        )}
      </>
    );
  }

  const final = message.structured;
  if (message.kind === 'decision' && final?.next_step && final?.final_output) {
    const extraEntries = Object.entries(final.final_output).filter(
      ([key]) => key !== 'content_markdown',
    );
    return (
      <>
        <p className="message-provenance">
          {message.received_after_stop ? '停止后收到 God 定稿，未执行交接' : 'God 最终定稿'} ·{' '}
          {nextStepLabel(final.next_step)}
        </p>
        <Markdown content={final.final_output.content_markdown || message.content_markdown || ''} />
        {extraEntries.length > 0 && (
          <details className="vote-output">
            <summary>查看完整交付内容</summary>
            <pre>{JSON.stringify(Object.fromEntries(extraEntries), null, 2)}</pre>
          </details>
        )}
      </>
    );
  }

  const status = godValidationLabels[message.validation_status];
  if (message.validation_status === 'rejected') {
    return (
      <details>
        <summary>{status} · 展开回复与原因</summary>
        {message.validation_diagnostic && <p className="notice">{message.validation_diagnostic}</p>}
        <Markdown content={message.content_markdown || ''} />
      </details>
    );
  }

  return (
    <>
      {status && <span className="message-provenance">{status}</span>}
      <Markdown content={message.content_markdown || ''} />
    </>
  );
}

function avatarInitial(sender: string): string {
  if (sender.startsWith('god')) return 'G';
  if (sender.includes('critic')) return 'C';
  if (sender.includes('boss')) return 'B';
  if (sender.includes('exploration')) return 'E';
  if (sender.includes('verify')) return 'V';
  if (sender.includes('implementation')) return 'I';
  return 'S';
}

type ChatMessageItemProps = {
  message: Data;
  previousMessage?: Data;
  selected: string | null;
  onSelect: (id: string) => void;
  onShowReference: (messageId: string) => void;
  onJumpArbitration: (arbitrationId: string) => void;
};

function ChatMessageItem({
  message,
  previousMessage,
  selected,
  onSelect,
  onShowReference,
  onJumpArbitration,
}: ChatMessageItemProps) {
  const sender = message.sender?.id || message.authored_by_agent_id || 'system';
  const showRoundDivider =
    message.discussion_round && message.discussion_round !== previousMessage?.discussion_round;
  const senderTarget = sender.startsWith('god/') ? 'god' : sender;
  const senderDisplay = sender.startsWith('god/')
    ? `God · ${sender.slice(4, 16)}`
    : sender.split('/').slice(-2).join(' / ');
  const timestamp = message.created_at
    ? new Date(message.created_at).toLocaleTimeString('zh-CN', {
        hour12: false,
        hour: '2-digit',
        minute: '2-digit',
      })
    : '';

  return (
    <article className="message" id={`message-${message.message_id}`}>
      {showRoundDivider ? (
        <div className="round-divider">讨论第 {message.discussion_round} 轮</div>
      ) : null}
      <div className="message-meta">
        <span className="avatar">{avatarInitial(sender)}</span>
        <button
          className="message-author"
          onClick={() => onSelect(senderTarget)}
          title={sender}
        >
          {senderDisplay}
        </button>
        <time>{timestamp}</time>
      </div>
      {message.reply_to_message_id && (
        <a
          className="reply-reference"
          href={`#message-${message.reply_to_message_id}`}
          onClick={event => {
            event.preventDefault();
            onShowReference(message.reply_to_message_id);
          }}
        >
          ↳ 引用消息 {message.reply_to_message_id.slice(-8)}
        </a>
      )}
      {message.kind === 'tool_call' ? (
        <ToolCall call={message} />
      ) : (
        <MessageContent message={message} />
      )}{' '}
      {message.decision_source === 'god' && (
        <span className="message-provenance">
          God 仲裁来源{message.arbitration_id ? ` · ${message.arbitration_id}` : ''}
        </span>
      )}
      {message.arbitration_id && selected !== 'god' && (
        <button
          className="text-button message-provenance"
          onClick={() => onJumpArbitration(message.arbitration_id)}
        >
          查看独立仲裁会话 <ArrowUpRight size={12} />
        </button>
      )}
      {['partial', 'interrupted'].includes(message.status) && (
        <span className="small muted">生成已中断，保留已有内容</span>
      )}
      {message.artifact_refs?.length > 0 && (
        <div className="attachment-list">
          {message.artifact_refs.map((artifact: any) => {
            const artifactId = typeof artifact === 'string' ? artifact : artifact.artifact_id;
            return (
              <a
                key={artifactId}
                href={`/api/artifacts/${encodeURIComponent(artifactId)}`}
                target="_blank"
                rel="noreferrer"
              >
                附件 <ArrowUpRight size={12} />
              </a>
            );
          })}
        </div>
      )}
    </article>
  );
}

function areMessageItemPropsEqual(
  prev: ChatMessageItemProps,
  next: ChatMessageItemProps,
): boolean {
  return (
    prev.message === next.message &&
    prev.previousMessage?.discussion_round === next.previousMessage?.discussion_round &&
    (!next.message.arbitration_id || (prev.selected === 'god') === (next.selected === 'god')) &&
    prev.onSelect === next.onSelect &&
    prev.onShowReference === next.onShowReference &&
    prev.onJumpArbitration === next.onJumpArbitration
  );
}

export default memo(ChatMessageItem, areMessageItemPropsEqual);
