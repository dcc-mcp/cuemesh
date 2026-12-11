import { lazy, Suspense, useCallback, useState, type ReactNode } from "react";
import { AgentWorkspace } from "@auroraview/agent-ui";
import "@auroraview/agent-ui/styles.css";
import { Button } from "@lobehub/ui";
import {
  ChevronRight,
  CircleAlert,
  Folder,
  FolderOpen,
  Layers3,
  MessageSquare,
  PanelLeft,
  PanelRight,
  Plus,
  Radio,
  RefreshCw,
  Search,
} from "lucide-react";
import { embeddedDccHost, type Agent, type Session } from "./api";
import { AgentAvatar, AgentMark } from "./identity";
import { RuntimeSettings } from "./runtime-settings";
import { messageTitle, useWorkspace } from "./use-workspace";
import { ViewportPreview, type ViewportTarget } from "./viewport-preview";

const Conversation = lazy(() => import("./conversation").then((module) => ({ default: module.Conversation })));

const dateFormat = new Intl.DateTimeFormat("zh-CN", { month: "short", day: "numeric" });
const timeFormat = new Intl.DateTimeFormat("zh-CN", { dateStyle: "short", timeStyle: "short" });

function timestamp(value: string, format: Intl.DateTimeFormat) {
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? "—" : format.format(date);
}

function ContextPanel({ agent, session, target, onClose }: {
  agent: Agent; session?: Session; target?: ViewportTarget; onClose: () => void;
}) {
  return (
    <aside className="context-panel" aria-label="Agent 详情">
      <div className="panel-header">
        <h2>Agent 详情</h2>
        <button
          className="icon-button"
          type="button"
          aria-label="关闭 Agent 详情"
          title="关闭 Agent 详情"
          onClick={onClose}
        >
          <PanelRight size={17} aria-hidden="true" />
        </button>
      </div>
      <ViewportPreview key={`${agent.id}:${target?.id ?? ""}`} agentId={agent.id} target={target} />
      <section className="agent-card">
        <AgentAvatar agent={agent} />
        <h3>{agent.name ?? agent.id}</h3>
        {agent.description && <p>{agent.description}</p>}
      </section>
      <dl className="context-meta">
        <div><dt>运行时</dt><dd>{agent.model || agent.type}</dd></div>
        {agent.provider && <div><dt>提供方</dt><dd>{agent.provider}</dd></div>}
      </dl>
      <details className="context-section" open>
        <summary><ChevronRight size={15} aria-hidden="true" /> 自定义指令</summary>
        <p className="instructions">{agent.instructions?.trim() || "此 Agent 尚未配置指令。"}</p>
      </details>
      {session && (
        <details className="context-section">
          <summary><ChevronRight size={15} aria-hidden="true" /> 会话信息</summary>
          <dl className="context-meta session-meta">
            <div><dt>会话 ID</dt><dd className="mono">{session.id}</dd></div>
            <div><dt>创建时间</dt><dd>{timestamp(session.created_at, timeFormat)}</dd></div>
          </dl>
        </details>
      )}
    </aside>
  );
}

export function Workspace({ accessAction }: { accessAction?: ReactNode }) {
  const host = embeddedDccHost()?.app;
  const [search, setSearch] = useState("");
  const [expanded, setExpanded] = useState<Record<string, boolean>>({});
  const query = search.trim().toLocaleLowerCase();
  const workspace = useWorkspace(Boolean(query));
  const {
    agent, agents, session, sessions, thread, threads, titles, indexingHistory,
    loading, creating, bootstrapError, workspaceError, managedDefault, discoveryPending,
  } = workspace;
  const [showContext, setShowContext] = useState(!host);
  const [showSidebar, setShowSidebar] = useState(true);
  const [activePanel, setActivePanel] = useState<"history" | "conversation" | "preview">("conversation");
  const [viewport, setViewport] = useState<{ scope: string; target?: ViewportTarget; explicit: boolean }>();
  const scope = session?.id ?? agent?.id ?? "";
  const setTarget = useCallback((target: ViewportTarget | undefined, explicit: boolean) => {
    setViewport({ scope, target, explicit });
  }, [scope]);
  const selection = viewport?.scope === scope ? viewport : undefined;
  const context = thread.messages.at(-1)?.context;
  const contextId = context?.attrs?.gateway_session;
  const displayId = context?.attrs?.display_id;
  const instanceType = context?.attrs?.instance_type;
  const historyTarget = !host && !selection?.explicit && context?.kind === "dcc"
    && typeof contextId === "string" && typeof displayId === "string"
    ? { id: contextId, app: context.app, label: displayId,
      instance_type: typeof instanceType === "string" ? instanceType : null } as const
    : undefined;
  const title = messageTitle(thread.messages) || thread.pending?.content || "新会话";

  const groups = agents.map((item) => {
    const groupMatches = [item.name, item.id, item.model]
      .some((label) => label?.toLocaleLowerCase().includes(query));
    const chats = sessions.filter((chat) => chat.agent_id === item.id).map((chat) => {
      const pending = threads[chat.id]?.pending;
      const known = titles[chat.id];
      return {
        session: chat,
        running: Boolean(pending),
        title: known || pending?.content || chat.title || (known === null ? "新会话" : `会话 ${chat.id.slice(-6)}`),
      };
    }).filter((chat) => !query || groupMatches || (
      chat.title.toLocaleLowerCase().includes(query) || chat.session.id.includes(query)
    ));
    return { agent: item, chats, groupMatches };
  }).filter((group) => !query || group.groupMatches || group.chats.length > 0);
  // Chat eligibility follows prompt admission (ACP entrypoint or model API),
  // not runtime availability. Availability only drives display and probe state.
  const canPrompt = agent?.can_chat === true;
  const hydrating = Boolean(session && (thread.loading || (!thread.loaded && !thread.error)));
  const blocked = !canPrompt || hydrating || creating || Boolean(thread.pending)
    || (workspace.running && !thread.pending) || Boolean(session && !thread.loaded);

  return (
    <AgentWorkspace className="workspace" preset={host ? "dcc" : "desktop"}
      layoutKey={host ? `cuemesh.web.${host}` : "cuemesh.web"}
      layout={{ historyPercent: 24, previewPercent: 24 }}
      labels={{ history: "会话", conversation: "对话", preview: "详情" }}
      resizeLabels={{ history: "调整会话侧栏宽度", preview: "调整详情宽度" }}
      selectedPanel={activePanel} onPanelChange={setActivePanel}
      previewVisible={showContext}
      preview={agent && <ContextPanel agent={agent} session={session} target={selection?.target ?? historyTarget}
        onClose={() => setShowContext(false)} />}
      history={showSidebar && (
        <aside className="sidebar" aria-label="会话侧栏">
          <div className="brand">
            <AgentMark />
            <span>CueMesh</span>
            <button
              className="icon-button sidebar-toggle"
              type="button"
              title="收起会话侧栏"
              aria-label="收起会话侧栏"
              onClick={() => setShowSidebar(false)}
            >
              <PanelLeft size={17} aria-hidden="true" />
            </button>
          </div>
          <Button
            id="chat-new-session"
            className="new-chat"
            type="primary"
            icon={<Plus size={18} aria-hidden="true" />}
            disabled={!canPrompt || loading || creating}
            onClick={() => { setActivePanel("conversation"); void workspace.createSession(); }}
          >
            新建会话
          </Button>

          <label className="history-search">
            <Search size={15} aria-hidden="true" />
            <input
              id="chat-history-search"
              type="search"
              aria-label="查找会话"
              placeholder="查找会话"
              value={search}
              onChange={(event) => setSearch(event.target.value)}
            />
          </label>
          <div className="sessions-heading">会话</div>
          <nav className="session-list" aria-label="会话列表">
            {groups.map(({ agent: group, chats }) => {
              const open = Boolean(query) || (expanded[group.id] ?? group.id === agent?.id);
              return (
                <div className="history-group" key={group.id}>
                  <button
                    type="button"
                    className="group-button"
                    aria-expanded={open}
                    disabled={Boolean(query)}
                    onClick={() => setExpanded((current) => ({ ...current, [group.id]: !open }))}
                  >
                    <ChevronRight className="group-chevron" size={13} aria-hidden="true" />
                    {open ? <FolderOpen size={16} aria-hidden="true" /> : <Folder size={16} aria-hidden="true" />}
                    <span className="group-name">{group.name ?? group.id}</span>
                    <span className="group-count">{chats.length}</span>
                  </button>
                  {open && (
                    <div className="group-threads">
                      {chats.map((chat) => (
                        <button
                          type="button"
                          key={chat.session.id}
                          id={`chat-session-${chat.session.id}`}
                          className={`session-item${chat.session.id === session?.id ? " active" : ""}`}
                          aria-current={chat.session.id === session?.id ? "page" : undefined}
                          title={chat.title}
                          onClick={() => { workspace.openSession(chat.session); setActivePanel("conversation"); }}
                        >
                          <MessageSquare size={13} aria-hidden="true" />
                          <span className="session-name">{chat.title}</span>
                          {chat.running
                            ? <span className="run-dot" aria-label="生成中" />
                            : <span className="session-date">{timestamp(chat.session.updated_at, dateFormat)}</span>}
                        </button>
                      ))}
                      {chats.length === 0 && <div className="empty-sessions">暂无会话</div>}
                    </div>
                  )}
                </div>
              );
            })}
            {query && (indexingHistory || groups.length === 0) && (
              <div className="empty-sessions" role="status">
                {indexingHistory ? "正在查找较早的会话…" : "没有匹配的会话"}
              </div>
            )}
          </nav>

          <div className="sidebar-footer">
            {agent && agents.length > 1 && (
              <label className="agent-select">
                <Layers3 size={15} aria-hidden="true" />
                <select aria-label="切换 Agent" value={agent.id} onChange={(event) => workspace.selectAgent(event.target.value)}>
                  {agents.map((item) => <option key={item.id} value={item.id}>{item.name ?? item.id}</option>)}
                </select>
              </label>
            )}
            <div className="connection-status" role="status">
              <span className={`connection-dot${bootstrapError ? " offline" : loading ? " loading" : ""}`} />
              {bootstrapError ? "连接中断" : loading ? "正在连接 CueMesh"
                : agent?.available_pending ? "正在探测本机运行时" : "CueMesh 已连接"}
            </div>
          </div>
        </aside>
      ) || undefined}>

      <div className="work-area">
        <header className="workbar">
          {!showSidebar && (
            <button
              className="icon-button open-sidebar"
              type="button"
              title="展开会话侧栏"
              aria-label="展开会话侧栏"
              onClick={() => setShowSidebar(true)}
            >
              <PanelLeft size={18} aria-hidden="true" />
            </button>
          )}
          <div className="workbar-title">
            <span className="workbar-label">对话</span>
            <ChevronRight size={14} aria-hidden="true" />
            <strong title={title}>{title}</strong>
          </div>
          {thread.pending && (
            <span className="run-state" role="status"><Radio size={14} aria-hidden="true" /> 生成中</span>
          )}
          {agent && (
            <Button
              className="settings-button"
              id="chat-agent-settings"
              type="default"
              aria-pressed={showContext}
              onClick={() => {
                setActivePanel(showContext ? "conversation" : "preview");
                setShowContext(!showContext);
              }}
              icon={<PanelRight size={16} aria-hidden="true" />}
            >
              Agent 详情
            </Button>
          )}
          {!loading && !bootstrapError && <RuntimeSettings agents={agents} onSaved={workspace.retry} />}
          {accessAction}
        </header>

        <div className="work-content">
          <main className="chat-area" aria-label="对话">
            {workspaceError && <p className="workspace-error" role="alert">{workspaceError}</p>}
            {bootstrapError ? (
              <div className="connection-error" role="alert">
                <CircleAlert size={26} aria-hidden="true" />
                <h1>无法连接 CueMesh</h1>
                <p>{bootstrapError}</p>
                <Button icon={<RefreshCw size={16} />} onClick={workspace.retry}>重试连接</Button>
              </div>
            ) : agent ? (
              <Suspense fallback={<div className="thread-loading" role="status">正在打开对话…</div>}>
                <Conversation
                  key={session?.id ?? agent.id}
                  agent={agent}
                  sessionId={session?.id}
                  messages={thread.messages}
                  pending={thread.pending}
                  loading={hydrating}
                  blocked={blocked}
                  readOnly={!canPrompt}
                  error={thread.error}
                  onNew={workspace.send}
                  onRetry={workspace.retry}
                  onViewportTarget={setTarget}
                />
              </Suspense>
            ) : (
              <div className="connection-error" role="status">
                <AgentMark />
                <h1>{loading ? "正在连接 CueMesh" : discoveryPending ? "正在检查运行时" : managedDefault ? "没有可对话的运行时" : "还没有 Agent"}</h1>
                {!loading && <p>{managedDefault ? "打开运行时设置，查看本机安装和登录状态。" : "在 CueMesh 清单中添加 Agent 后刷新页面。"}</p>}
              </div>
            )}
          </main>
        </div>
      </div>
    </AgentWorkspace>
  );
}
