export interface Agent {
  id: string;
  name?: string;
  type: string;
  avatar?: string;
  provider?: string;
  model?: string;
  description?: string;
  instructions?: string;
  capabilities: Record<string, string>;
}

export interface Session {
  id: string;
  agent_id: string;
  status: string;
  created_at: string;
  updated_at: string;
}

export interface Message {
  id: string;
  role: string;
  content: string;
  created_at: string;
}

export interface Run {
  id: string;
  session_id: string;
  status: string;
  error?: string;
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(`/api/v1${path}`, init);
  if (!response.ok) {
    const body: { error?: unknown; message?: unknown } | null = await response.json().catch(() => null);
    const detail = body?.message ?? body?.error;
    throw new Error(typeof detail === "string" ? detail : `CueMesh 请求失败（HTTP ${response.status}）`);
  }
  return response.json() as Promise<T>;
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
  agents: (signal: AbortSignal) => request<{ agents: Agent[] }>("/agents", { signal }),
  sessions: (signal: AbortSignal) => request<{ sessions: Session[] }>("/sessions", { signal }),
  createSession: (agentId: string) => post<Session>("/sessions", { agent_id: agentId }),
  messages: (id: string, signal?: AbortSignal) =>
    request<{ messages: Message[] }>(`${sessionPath(id)}/messages`, { signal }),
  session: (id: string) => request<Session>(sessionPath(id)),
  createRun: (id: string, content: string, key: string) =>
    post<Run>(`${sessionPath(id)}/runs`, { content }, key),
};

export function errorMessage(error: unknown) {
  return error instanceof Error ? error.message : "CueMesh 请求失败";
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
