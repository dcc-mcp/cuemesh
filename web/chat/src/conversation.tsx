import { useEffect, useMemo, useState } from "react";
import { AgentThread } from "@auroraview/agent-ui";
import { api, embeddedDccHost, type Agent, type DccInstance, type Message, type RunOptions, type RunOptionsCatalog, type SourceContext } from "./api";
import type { PendingTurn } from "./use-workspace";
import { AgentAvatar } from "./identity";
import { StudioPlan } from "./studio-plan";
import { DccTools } from "./dcc-tools";

const timeFormat = new Intl.DateTimeFormat("zh-CN", { hour: "2-digit", minute: "2-digit" });
const labels = {
  history: "对话记录", input: "消息", placeholder: "输入消息…", send: "发送",
  stop: "停止", waiting: "等待首段回复", copy: "复制回复", latest: "跳到最新消息",
};
const effortLabels: Record<string, string> = { low: "低", medium: "中", high: "高", xhigh: "很高", max: "最高" };
const tierLabels: Record<string, string> = { standard: "标准", fast: "快速" };
const instanceLabels = { gui: "GUI", standalone: "Standalone" };

function sourceLabel(context?: SourceContext) {
  const displayId = context?.attrs?.display_id;
  return context?.kind === "dcc" && typeof displayId === "string" ? displayId : context?.app;
}

interface ConversationProps {
  agent: Agent;
  sessionId?: string;
  messages: Message[];
  pending?: PendingTurn;
  loading: boolean;
  blocked: boolean;
  readOnly: boolean;
  error?: string;
  onNew: (content: string, options?: RunOptions, instanceId?: string) => Promise<void>;
  onRetry: () => void;
  onViewportTarget: (target: DccInstance | undefined, explicit: boolean) => void;
}

export function Conversation({ agent, sessionId, messages, pending, loading, blocked, readOnly,
  error, onNew, onRetry, onViewportTarget }: ConversationProps) {
  const [catalog, setCatalog] = useState<RunOptionsCatalog>();
  const [options, setOptions] = useState<RunOptions>({});
  const [optionsUnavailable, setOptionsUnavailable] = useState(false);
  const [instances, setInstances] = useState<DccInstance[]>([]);
  const [instanceId, setInstanceId] = useState("");
  const [planRunning, setPlanRunning] = useState(false);
  const host = embeddedDccHost();
  const native = host && instances.filter((item) => item.app === host.app && item.host_pid === Number(host.pid));
  const target = instanceId ? instances.find((item) => item.id === instanceId) : native?.length === 1 ? native[0] : undefined;
  const appNames: Record<string, string> = { maya: "Maya", blender: "Blender", "3dsmax": "3ds Max", unreal: "Unreal" };
  const scope = target ? `${instanceId ? "已选" : "当前"} ${appNames[target.app] ?? target.app}`
    : instanceId ? "所选实例离线" : host?.app ? `${appNames[host.app] ?? host.app} · 等待 MCP` : "全局上下文";

  useEffect(() => setInstanceId(""), [sessionId, agent.id]);
  useEffect(() => onViewportTarget(target, Boolean(instanceId)), [target, instanceId, onViewportTarget]);

  useEffect(() => {
    if (readOnly) return;
    const abort = new AbortController();
    api.runOptions(agent.id, abort.signal)
      .then((data) => {
        if (!abort.signal.aborted) setCatalog(data);
      })
      .catch(() => {
        if (!abort.signal.aborted) setOptionsUnavailable(true);
      });
    const refreshInstances = () => {
      void api.dccInstances(abort.signal)
        .then(({ instances: live }) => {
          if (!abort.signal.aborted) setInstances(live);
        })
        .catch(() => {
          if (!abort.signal.aborted) setInstances([]);
        });
    };
    refreshInstances();
    window.addEventListener("focus", refreshInstances);
    return () => {
      window.removeEventListener("focus", refreshInstances);
      abort.abort();
    };
  }, [agent.id, readOnly]);

  const history = useMemo(() => messages.map((message) => ({
    ...message,
    content: message.role === "assistant" ? message.content.split("\x60\x60\x60dcc-plan\n", 1)[0].trimEnd() : message.content,
    createdAt: new Date(message.created_at),
    source: sourceLabel(message.context),
  })), [messages]);
  const current = pending && {
    key: pending.id, input: pending.content, text: pending.reply, createdAt: pending.createdAt,
    source: sourceLabel(pending.context),
  };
  const identity = <span className="composer-agent"><AgentAvatar agent={agent} />{agent.name ?? agent.id}</span>;
  const last = messages.at(-1);
  const showPlan = sessionId && last?.role === "assistant" && last.content.includes("\x60\x60\x60dcc-plan\n");
  const settings = catalog && [
    { key: "model", label: "模型", values: catalog.models, names: catalog.model_labels },
    { key: "tier", label: "档位", values: catalog.tiers.filter((tier) =>
      tier !== "fast" || (!!options.model && catalog.fast_models?.includes(options.model))), names: tierLabels },
    { key: "effort", label: "思考强度", values: catalog.efforts, names: effortLabels },
  ] as const;
  function setOption(key: keyof RunOptions, value: string) {
    setOptions((current) => {
      const next = { ...current, [key]: value || undefined };
      if (key === "model" && current.tier === "fast" && !catalog?.fast_models?.includes(value)) {
        next.tier = undefined;
      }
      return next;
    });
  }

  return <AgentThread
    messages={history}
    pending={current}
    enabled={!blocked && !planRunning}
    onSend={(content) => onNew(content, options, instanceId || undefined)}
    formatTime={timeFormat.format}
    inputId="chat-input"
    sendId="chat-send"
    labels={{ ...labels, placeholder: readOnly ? "当前 Agent 仅可查看历史" : host ? "描述当前场景的任务…" : "描述任务，或用 @ 选择实例…" }}
    assistantIdentity={identity}
    targets={readOnly ? undefined : {
      items: instances.map(({ id, app, label, version, files, instance_type }) => ({
        id, label,
        badge: instance_type === "gui" || instance_type === "standalone"
          ? instanceLabels[instance_type]
          : instance_type ?? "未确认",
        detail: [version && !label.includes(version) ? version : undefined, ...(files ?? [])].filter(Boolean).join(" · "),
        keywords: [app, version ?? ""],
      })),
      selectedId: instanceId || undefined,
      onSelect: (id) => setInstanceId(id ?? ""),
      label: "选择 DCC 实例",
      clearLabel: "清除 DCC 实例",
      emptyLabel: "没有匹配的在线 DCC 实例",
      unavailableLabel: "所选 DCC 实例已离线",
    }}
    controls={<div className="composer-options">
      {!readOnly && <DccTools key={target?.id ?? scope} target={target} label={scope} />}
      {settings && <details className="dcc-tools"><summary>运行设置</summary><div className="dcc-tools-panel">
        {settings.filter((setting) => setting.values.length > 0).map(({ key, label, values, names }) => (
        <label key={key}>
          {label}
          <select aria-label={label} value={options[key] ?? ""} disabled={blocked}
            onChange={(event) => setOption(key, event.target.value)}>
            <option value="">默认</option>
            {values.map((value) => <option key={value} value={value}>{names?.[value] ?? value}</option>)}
          </select>
        </label>
        ))}</div></details>}
      {optionsUnavailable && <span role="status">模型设置暂时不可用</span>}
      {pending && !pending.connected && <span role="status">正在重新连接</span>}
    </div>}
    emptyState={loading ? <div className="thread-loading" role="status">正在读取对话…</div>
      : error ? undefined : <div className="empty-thread">
        <AgentAvatar agent={agent} />
        <h1>{readOnly ? "暂无对话消息" : "开始一段对话"}</h1>
      </div>}
    renderAssistantExtension={(messageId) => showPlan && messageId === last.id &&
      <StudioPlan key={last.id} sessionId={sessionId} messageId={last.id}
        busy={blocked || !!pending} onRunning={setPlanRunning} />}
    status={error && <div className="thread-error" role="alert">
      <p>{error}</p>
      <button type="button" className="text-button" onClick={onRetry}>重新读取对话</button>
    </div>}
  />;
}
