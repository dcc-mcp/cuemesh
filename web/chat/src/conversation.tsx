import { createContext, lazy, Suspense, useContext, useMemo } from "react";
import {
  ActionBarPrimitive,
  AssistantRuntimeProvider,
  ComposerPrimitive,
  MessagePrimitive,
  ThreadPrimitive,
  useAuiState,
  useExternalStoreRuntime,
  type AppendMessage,
  type ThreadMessageLike,
} from "@assistant-ui/react";
import { ArrowDown, ArrowUp, Check, Copy, LoaderCircle } from "lucide-react";
import type { Agent, Message } from "./api";
import type { PendingTurn } from "./use-workspace";
import { AgentAvatar, AgentMark } from "./identity";

const Streamdown = lazy(() => import("@lobehub/streamdown").then((module) => ({ default: module.Streamdown })));

const timeFormat = new Intl.DateTimeFormat("zh-CN", { hour: "2-digit", minute: "2-digit" });
const ConversationAgent = createContext<Agent | undefined>(undefined);

function modelMessage(message: Message): ThreadMessageLike[] {
  if (message.role !== "user" && message.role !== "assistant") return [];
  return [{
    id: message.id,
    role: message.role,
    content: [{ type: "text", text: message.content }],
    createdAt: new Date(message.created_at),
  }];
}

function includePending(history: Message[], pending?: PendingTurn): ThreadMessageLike[] {
  const messages = history.flatMap(modelMessage);
  if (pending) {
    messages.push({
      id: `${pending.id}-user`,
      role: "user",
      content: [{ type: "text", text: pending.content }],
      createdAt: pending.createdAt,
    }, {
      id: `${pending.id}-assistant`,
      role: "assistant",
      content: [{ type: "text", text: pending.reply }],
      status: { type: "running" },
      createdAt: pending.createdAt,
    });
  }
  return messages;
}

function MessageTime() {
  const created = useAuiState((state) => state.message.createdAt);
  if (!created || Number.isNaN(created.getTime())) return null;
  return <time dateTime={created.toISOString()}>{timeFormat.format(created)}</time>;
}

function UserMessage() {
  return (
    <MessagePrimitive.Root className="message user-message">
      <div className="message-label">你 <MessageTime /></div>
      <div className="user-text"><MessagePrimitive.Parts /></div>
    </MessagePrimitive.Root>
  );
}

function AssistantText({ text }: { text: string }) {
  if (!text) return null;
  return (
    <div className="markdown">
      <Suspense fallback={<p className="plain-reply">{text}</p>}>
        <Streamdown content={text} />
      </Suspense>
    </div>
  );
}

function AssistantMessage() {
  const agent = useContext(ConversationAgent);
  const running = useAuiState((state) => state.message.status?.type === "running");
  const hasText = useAuiState((state) => state.message.content.some(
    (part) => part.type === "text" && part.text.length > 0,
  ));
  const copied = useAuiState((state) => state.message.isCopied);

  return (
    <MessagePrimitive.Root className="message assistant-message">
      <div className="assistant-avatar"><AgentAvatar agent={agent} /></div>
      <div className="assistant-main">
        <div className="message-label">
          <strong>{agent?.name ?? "Agent"}</strong>
          <MessageTime />
        </div>
        {running && !hasText && (
          <p className="generation-wait" role="status">
            <LoaderCircle size={15} aria-hidden="true" /> 等待首段回复
          </p>
        )}
        <MessagePrimitive.Parts components={{ Text: AssistantText }} />
        {!running && (
          <ActionBarPrimitive.Root className="message-actions" hideWhenRunning>
            <ActionBarPrimitive.Copy asChild>
              <button type="button" className="icon-button" title="复制回复" aria-label="复制回复">
                {copied ? <Check size={15} /> : <Copy size={15} />}
              </button>
            </ActionBarPrimitive.Copy>
          </ActionBarPrimitive.Root>
        )}
      </div>
    </MessagePrimitive.Root>
  );
}

interface ConversationProps {
  agent: Agent;
  messages: Message[];
  pending?: PendingTurn;
  loading: boolean;
  blocked: boolean;
  readOnly: boolean;
  error?: string;
  onNew: (content: string) => Promise<void>;
  onRetry: () => void;
}

const messageComponents = { UserMessage, AssistantMessage };
const identityMessage = (message: ThreadMessageLike) => message;

export function Conversation({
  agent, messages, pending, loading, blocked, readOnly, error, onNew, onRetry,
}: ConversationProps) {
  const viewMessages = useMemo(() => includePending(messages, pending), [messages, pending]);
  const runtime = useExternalStoreRuntime({
    messages: viewMessages,
    convertMessage: identityMessage,
    isLoading: loading,
    isRunning: Boolean(pending),
    onNew: async (message: AppendMessage) => {
      const content = message.content
        .flatMap((part) => part.type === "text" ? [part.text] : [])
        .join("\n")
        .trim();
      if (content && !blocked) await onNew(content);
    },
  });

  return (
    <ConversationAgent.Provider value={agent}>
      <AssistantRuntimeProvider runtime={runtime}>
        <ThreadPrimitive.Root className="thread">
          <ThreadPrimitive.Viewport className="viewport" autoScroll>
            <div className="transcript">
              {loading && viewMessages.length === 0 ? (
                <div className="thread-loading" role="status">正在读取对话…</div>
              ) : (
                <ThreadPrimitive.Empty>
                  {!error && (
                    <div className="empty-thread">
                      <AgentMark />
                      <h1>{readOnly ? "暂无对话消息" : "开始一段对话"}</h1>
                      {!readOnly && <p>向 {agent.name ?? agent.id} 提问。</p>}
                    </div>
                  )}
                </ThreadPrimitive.Empty>
              )}
              <ThreadPrimitive.Messages components={messageComponents} />
              {error && (
                <div className="thread-error" role="alert">
                  <p>{error}</p>
                  <button type="button" className="text-button" onClick={onRetry}>重新读取对话</button>
                </div>
              )}
            </div>
          </ThreadPrimitive.Viewport>
          <div className="composer-dock">
            <ThreadPrimitive.ScrollToBottom asChild>
              <button type="button" className="jump-bottom" title="跳到最新消息" aria-label="跳到最新消息">
                <ArrowDown size={16} aria-hidden="true" />
              </button>
            </ThreadPrimitive.ScrollToBottom>
            <ComposerPrimitive.Root className="composer">
              <ComposerPrimitive.Input
                id="chat-input"
                className="composer-input"
                aria-label="消息"
                placeholder={readOnly ? "当前 Agent 仅可查看历史" : blocked && !pending ? "等待当前操作完成…" : "输入消息…"}
                autoComplete="off"
                addAttachmentOnPaste={false}
                rows={1}
                disabled={blocked && !pending}
              />
              <div className="composer-tools">
                <span className="composer-agent"><AgentAvatar agent={agent} />{agent.name ?? agent.id}</span>
                <ComposerPrimitive.Send
                  id="chat-send"
                  className="send-button"
                  aria-label="发送"
                  title="发送"
                  disabled={blocked}
                >
                  {pending
                    ? <LoaderCircle size={18} aria-hidden="true" />
                    : <ArrowUp size={20} aria-hidden="true" />}
                </ComposerPrimitive.Send>
              </div>
            </ComposerPrimitive.Root>
            <div className="composer-note" aria-live="polite">
              {pending
                ? pending.connected
                  ? pending.reply ? "正在接收回复" : "消息已提交，等待 Agent 回复"
                  : "正在重新连接消息事件"
                : readOnly ? "配置 ACP 入口后可继续对话" : "Enter 发送 · Shift + Enter 换行"}
            </div>
          </div>
        </ThreadPrimitive.Root>
      </AssistantRuntimeProvider>
    </ConversationAgent.Provider>
  );
}
