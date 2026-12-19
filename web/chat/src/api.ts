export interface Agent {
  id: string;
  name?: string;
  type: string;
  avatar?: string;
  provider?: string;
  model?: string;
  description?: string;
  instructions?: string;
  available?: boolean;
  available_pending?: boolean;
  can_chat: boolean;
  capabilities: Record<string, string>;
}

export interface RuntimeStatus {
  id: string;
  name: string;
  installed: boolean;
  availability: "available" | "checking" | "needs_login" | "needs_configuration" | "needs_verification" | "unavailable" | "missing";
}

export interface Runtimes {
  execution_host?: "service";
  discovery_pending?: boolean;
  local_discovery?: { runtimes: RuntimeStatus[] } | null;
  installed_commands?: { id: string; name: string; command: string }[];
  runtimes: { agent_id: string; name?: string; entrypoints: Record<string, { available: boolean }> }[];
}

export interface Session {
  id: string;
  agent_id: string;
  status: string;
  created_at: string;
  updated_at: string;
  title?: string | null;
}

export interface Message {
  id: string;
  role: string;
  content: string;
  created_at: string;
  context?: SourceContext;
}

export interface SourceContext {
  kind: "dcc" | "channel" | "runtime" | "browser" | "shell" | "other";
  app: string;
  host?: string;
  captured_at?: string;
  attrs?: Record<string, unknown>;
}

export interface DccInstance {
  id: string;
  app: string;
  label: string;
  version?: string | null;
  instance_type?: string | null;
  files?: string[];
  host_pid?: number | null;
}

export interface DccSkill {
  name: string;
  loaded: boolean;
  tool_count: number;
}

export interface Run {
  id: string;
  session_id: string;
  status: string;
  error?: string;
}

export interface RunOptions {
  model?: string;
  tier?: string;
  effort?: string;
}

export interface RunOptionsCatalog {
  models: string[];
  model_labels?: Record<string, string>;
  tiers: string[];
  efforts: string[];
  fast_models?: string[];
}

export interface DccExecution {
  status: "running" | "completed" | "failed";
  completed_steps: number;
  error?: string;
}

export interface DccPlanStep {
  action: string;
  name?: string;
  shape?: string;
  size?: number;
  location?: number[];
  scale?: number[];
  frame?: number;
  channel?: string;
  width?: number;
  segments?: number;
}

export interface DccProposal {
  message_id?: string;
  plan: { summary: string; steps: DccPlanStep[] } | null;
  context?: SourceContext;
  execution?: DccExecution | null;
}

async function fetchApi(path: string, init?: RequestInit): Promise<Response> {
  const response = await fetch(`/api/v1${path}`, init);
  if (!response.ok) {
    if (response.status === 401) window.dispatchEvent(new Event("cuemesh:unauthorized"));
    const body: { error?: unknown; message?: unknown } | null = await response.json().catch(() => null);
    const detail = body?.message ?? body?.error;
    throw new Error(typeof detail === "string" ? detail : `CueMesh 请求失败（HTTP ${response.status}）`);
  }
  return response;
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  return (await fetchApi(path, init)).json() as Promise<T>;
}

function post<T>(path: string, body: object, idempotencyKey?: string): Promise<T> {
  const headers = new Headers({ "content-type": "application/json" });
  if (idempotencyKey) headers.set("Idempotency-Key", idempotencyKey);
  return request<T>(path, {
    method: "POST",
    headers,
    body: JSON.stringify(body),
  });
}

const sessionPath = (id: string) => `/sessions/${encodeURIComponent(id)}`;

export const api = {
  agents: (signal: AbortSignal) => request<{ agents: Agent[]; default_agent_id?: string | null; discovery_pending?: boolean }>("/agents", { signal }),
  runtimes: (signal: AbortSignal, refresh = false) =>
    request<Runtimes>(refresh ? "/runtimes?refresh=true" : "/runtimes", { signal, cache: "no-store" }),
  preferences: async () => {
    const response = await fetchApi("/settings/preferences", { cache: "no-store" });
    const data = await response.json() as { default_agent_id?: string | null };
    return { defaultAgentId: data.default_agent_id ?? "", revision: response.headers.get("etag") };
  },
  setDefaultAgent: (id: string, revision: string) =>
    request("/settings/preferences", {
      method: "PATCH",
      headers: { "Content-Type": "application/json", "If-Match": revision },
      body: JSON.stringify({ default_agent_id: id || null }),
    }),
  sessions: (signal: AbortSignal) => request<{ sessions: Session[] }>("/sessions", { signal, cache: "no-store" }),
  createSession: (agentId: string) => post<Session>("/sessions", { agent_id: agentId }),
  messages: (id: string, signal?: AbortSignal) =>
    request<{ messages: Message[]; event_cursor: number }>(`${sessionPath(id)}/messages`, { signal, cache: "no-store" }),
  session: (id: string) => request<Session>(sessionPath(id)),
  runOptions: (agentId: string, signal: AbortSignal) =>
    request<RunOptionsCatalog>(`/agents/${encodeURIComponent(agentId)}/run-options`, { signal }),
  dccInstances: (signal: AbortSignal) =>
    request<{ instances: DccInstance[] }>("/dcc/instances", { signal }),
  dccContext: (selector: { app: string; pid: string } | { instance_id: string }) =>
    request<SourceContext>(`/dcc/context?${new URLSearchParams(selector)}`),
  dccSkills: (instanceId: string, signal?: AbortSignal) =>
    request<{ skills: DccSkill[] }>(`/dcc/instances/${encodeURIComponent(instanceId)}/skills`, { signal }),
  loadDccSkill: (instanceId: string, name: string) =>
    post(`/dcc/instances/${encodeURIComponent(instanceId)}/skills`, { name }),
  dccPlan: (sessionId: string, signal: AbortSignal) =>
    request<DccProposal>(`${sessionPath(sessionId)}/dcc-plan`, { signal }),
  viewport: async (agentId: string, instanceId: string, signal: AbortSignal) => {
    const response = await fetchApi(
      `/agents/${encodeURIComponent(agentId)}/studio/instances/${encodeURIComponent(instanceId)}/preview`,
      { method: "POST", signal, headers: { Accept: "image/png" } },
    );
    if (response.headers.get("content-type") !== "image/png") throw new Error("视口返回了不支持的图像格式");
    return response.blob();
  },
  approveDccPlan: (sessionId: string, messageId: string, instanceId: string) =>
    post<DccExecution>(`${sessionPath(sessionId)}/dcc-plan`, { message_id: messageId, instance_id: instanceId }),
  createRun: (id: string, content: string, key: string, options?: RunOptions, context?: SourceContext) =>
    post<Run>(`${sessionPath(id)}/runs`, { content, options, context }, key),
};

export function embeddedDccHost() {
  const query = new URLSearchParams(window.location.search);
  const app = query.get("dcc_app");
  const pid = query.get("dcc_pid");
  return app || pid ? { app, pid } : undefined;
}

export async function captureContext(instanceId?: string): Promise<SourceContext | undefined> {
  if (instanceId) return api.dccContext({ instance_id: instanceId });
  const host = embeddedDccHost();
  if (!host) return;
  if (!host.app || !host.pid) throw new Error("宿主身份不完整");
  return api.dccContext({ app: host.app, pid: host.pid });
}

export function errorMessage(error: unknown) {
  return error instanceof Error ? error.message : "CueMesh 请求失败";
}

export function watchSession(id: string, after: number, onChange: (message?: Message) => void, onPacing?: (interval: number) => void) {
  const stream = new EventSource(`/api/v1${sessionPath(id)}/events?after=${after}`);
  stream.addEventListener("message.created", (event: MessageEvent<string>) => {
    try {
      const message = JSON.parse(event.data).message;
      if (message?.session_id === id && typeof message.id === "string" && typeof message.role === "string"
        && typeof message.content === "string" && typeof message.created_at === "string") {
        onChange(message);
      } else onChange();
    } catch { onChange(); }
  });
  stream.addEventListener("session.imported", () => onChange());
  stream.addEventListener("live.config", (event: MessageEvent<string>) => {
    try {
      const interval = JSON.parse(event.data).keepalive_ms;
      if (typeof interval === "number" && Number.isFinite(interval)) onPacing?.(Math.max(5000, Math.min(interval, 60000)));
    } catch { /* Keep the last valid pacing suggestion. */ }
  });
  stream.onerror = () => onChange();
  return () => stream.close();
}

export function watchRun(
  runId: string,
  signal: AbortSignal,
  onUpdate: (delta: string, connected: boolean, reset?: boolean) => void,
): Promise<void> {
  if (signal.aborted) return Promise.reject(signal.reason);
  return new Promise((resolve, reject) => {
    const stream = new EventSource("/api/v1/runs/" + encodeURIComponent(runId) + "/events");
    const close = (error?: unknown) => {
      stream.close();
      signal.removeEventListener("abort", abort);
      if (error) reject(error);
      else resolve();
    };
    const abort = () => close(signal.reason || new Error("Run subscription stopped"));
    signal.addEventListener("abort", abort, { once: true });
    stream.onopen = () => onUpdate("", true);
    stream.onerror = () => {
      if (stream.readyState === EventSource.CLOSED) close(new Error("CueMesh 运行事件流已关闭"));
      else onUpdate("", false);
    };
    stream.addEventListener("prompt.started", () => onUpdate("", true, true));
    stream.addEventListener("prompt.retry_wait", () => onUpdate("", true, true));
    stream.addEventListener("prompt.delta", (event: MessageEvent<string>) => {
      onUpdate(JSON.parse(event.data).delta ?? "", true);
    });
    stream.addEventListener("prompt.completed", () => close());
    stream.addEventListener("prompt.failed", (event: MessageEvent<string>) => {
      close(new Error(JSON.parse(event.data).error || "Agent 运行失败"));
    });
    stream.addEventListener("prompt.cancelled", () => close(new Error("运行已取消")));
  });
}
