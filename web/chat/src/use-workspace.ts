import { useCallback, useEffect, useRef, useState } from "react";
import { api, captureContext, embeddedDccHost, errorMessage, watchRun, watchSession, type Agent, type Message, type RunOptions, type Session, type SourceContext } from "./api";

export interface PendingTurn {
  id: string;
  content: string;
  reply: string;
  createdAt: Date;
  connected: boolean;
  context?: SourceContext;
}

interface Thread {
  messages: Message[];
  loaded: boolean;
  loading: boolean;
  error?: string;
  pending?: PendingTurn;
}

interface Selection {
  agentId?: string;
  sessionId?: string;
}

const emptyThread: Thread = { messages: [], loaded: false, loading: false };

export function messageTitle(messages: Message[]) {
  return messages.find((message) => message.role === "user")?.content.trim().replace(/\s+/g, " ") || null;
}

export function useWorkspace(searchHistory: boolean) {
  const host = embeddedDccHost();
  const hostScope = host ? `${host.app}:${host.pid}` : undefined;
  const selectionKey = hostScope ? `cuemesh-chat.session.${hostScope}` : "cuemesh-chat.session";
  const [agents, setAgents] = useState<Agent[]>([]);
  const [sessions, setSessions] = useState<Session[]>([]);
  const [selection, setSelection] = useState<Selection>({});
  const [threads, setThreads] = useState<Record<string, Thread>>({});
  const [titles, setTitles] = useState<Record<string, string | null>>({});
  const [indexingHistory, setIndexingHistory] = useState(false);
  const titleCache = useRef(new Map<string, string | null>());
  const [loading, setLoading] = useState(true);
  const [managedDefault, setManagedDefault] = useState(false);
  const [discoveryPending, setDiscoveryPending] = useState(false);
  const explicitAgent = useRef<string>(undefined);
  const [bootstrapError, setBootstrapError] = useState<string>();
  const [workspaceError, setWorkspaceError] = useState<string>();
  const [refresh, setRefresh] = useState(0);
  const [creating, setCreating] = useState(false);
  const selected = useRef<Selection>({});
  const running = useRef(new Set<string>());
  const createInFlight = useRef(false);
  const sending = useRef(false);
  const refreshActiveThread = useRef<(sessionId: string) => void>(undefined);
  const indexRevision = useRef(0);

  const recordTitle = useCallback((id: string, messages: Message[]) => {
    const title = messageTitle(messages);
    if (titleCache.current.get(id) === title) return;
    titleCache.current.set(id, title);
    setTitles((current) => ({ ...current, [id]: title }));
  }, []);

  const updateThread = useCallback((id: string, change: (previous: Thread) => Thread) => {
    setThreads((previous) => {
      const next = change(previous[id] ?? emptyThread);
      return next === previous[id] ? previous : { ...previous, [id]: next };
    });
  }, []);

  const select = useCallback((next: Selection) => {
    selected.current = next;
    setSelection(next);
    if (next.sessionId) localStorage.setItem(selectionKey, next.sessionId);
    else localStorage.removeItem(selectionKey);
  }, [selectionKey]);

  useEffect(() => {
    const abort = new AbortController();
    setLoading(true);
    setBootstrapError(undefined);

    Promise.all([api.agents(abort.signal), api.sessions(abort.signal)])
      .then(([agentData, sessionData]) => {
        if (abort.signal.aborted) return;
        setAgents(agentData.agents);
        setSessions(sessionData.sessions);
        const agentIds = new Set(agentData.agents.map((agent) => agent.id));
        const stored = localStorage.getItem(selectionKey);
        const visible = sessionData.sessions.filter((item) => agentIds.has(item.agent_id));
        const managed = agentData.default_agent_id !== undefined;
        setManagedDefault(managed);
        setDiscoveryPending(Boolean(agentData.discovery_pending));
        const session = visible.find((item) => item.id === stored)
          ?? (hostScope || managed ? undefined : visible[0]);
        const automatic = managed
          ? agentData.default_agent_id
          : (agentData.agents.find((item) => item.capabilities.acp === "supported") ?? agentData.agents[0])?.id;
        const chosen = explicitAgent.current;
        select({
          agentId: session?.agent_id ?? (chosen && agentIds.has(chosen) ? chosen : automatic ?? undefined),
          sessionId: session?.id,
        });
      })
      .catch((error: unknown) => {
        if (!abort.signal.aborted) setBootstrapError(errorMessage(error));
      })
      .finally(() => {
        if (!abort.signal.aborted) setLoading(false);
      });

    return () => abort.abort();
  }, [refresh, select, selectionKey, hostScope]);

  useEffect(() => {
    if (!discoveryPending || loading || bootstrapError) return;
    const abort = new AbortController();
    let timer: number;
    async function refreshDiscovery() {
      try {
        const data = await api.agents(abort.signal);
        if (abort.signal.aborted) return;
        setAgents(data.agents);
        if (!selected.current.agentId && data.default_agent_id) {
          select({ agentId: data.default_agent_id });
        }
        setDiscoveryPending(Boolean(data.discovery_pending));
        if (!data.discovery_pending) return;
      } catch {
        if (abort.signal.aborted) return;
      }
      timer = window.setTimeout(refreshDiscovery, 350);
    }
    timer = window.setTimeout(refreshDiscovery, 350);
    return () => { abort.abort(); window.clearTimeout(timer); };
  }, [bootstrapError, discoveryPending, loading, select]);

  useEffect(() => {
    if (!selection.sessionId) return;
    const id = selection.sessionId;
    const abort = new AbortController();
    let closeEvents: (() => void) | undefined;
    let reading = false;
    let dirty = false;
    let retryTimer: number | undefined;
    updateThread(id, (current) => ({ ...current, loading: !current.loaded, error: undefined }));

    async function synchronize() {
      dirty = true;
      if (reading || running.current.has(id)) return;
      reading = true;
      while (dirty && !abort.signal.aborted && !running.current.has(id)) {
        dirty = false;
        try {
          const { messages, event_cursor } = await api.messages(id, abort.signal);
          if (abort.signal.aborted) break;
          closeEvents ??= watchSession(id, event_cursor ?? -1, refreshMessages);
          if (running.current.has(id)) break;
          recordTitle(id, messages);
          updateThread(id, (current) => ({
            ...current,
            messages: current.messages.length > messages.length ? current.messages : messages,
            loaded: true,
            loading: false,
            error: undefined,
          }));
        } catch (error) {
          if (!abort.signal.aborted) {
            updateThread(id, (current) => current.loaded
              ? current : { ...current, loading: false, error: errorMessage(error) });
            retryTimer = window.setTimeout(refreshMessages, 2000);
          }
          break;
        }
      }
      reading = false;
    }

    function refreshMessages() {
      window.clearTimeout(retryTimer);
      void synchronize();
    }

    refreshActiveThread.current = (sessionId) => {
      if (sessionId === id) refreshMessages();
    };
    refreshMessages();
    window.addEventListener("focus", refreshMessages);
    return () => {
      refreshActiveThread.current = undefined;
      abort.abort();
      closeEvents?.();
      window.clearTimeout(retryTimer);
      window.removeEventListener("focus", refreshMessages);
    };
  }, [selection.sessionId, refresh, recordTitle, updateThread]);

  useEffect(() => {
    if (loading || bootstrapError) return;
    const abort = new AbortController();
    let timer: number;
    async function refreshIndex() {
      const revision = indexRevision.current;
      try {
        const { sessions: latest } = await api.sessions(abort.signal);
        if (!abort.signal.aborted && revision === indexRevision.current) {
          setSessions(latest);
        }
      } catch {
        // Keep the visible session index through a temporary disconnect.
      } finally {
        if (!abort.signal.aborted) timer = window.setTimeout(refreshIndex, 5000);
      }
    }
    timer = window.setTimeout(refreshIndex, 5000);
    return () => {
      abort.abort();
      window.clearTimeout(timer);
    };
  }, [loading, bootstrapError]);

  function openSession(session: Session) {
    select({ agentId: session.agent_id, sessionId: session.id });
  }

  function selectAgent(id: string) {
    explicitAgent.current = id;
    const session = hostScope ? undefined : sessions.find((item) => item.agent_id === id);
    select({ agentId: id, sessionId: session?.id });
  }

  async function createSession(origin = selected.current): Promise<Session | undefined> {
    if (!origin.agentId || createInFlight.current) return;
    createInFlight.current = true;
    setCreating(true);
    setWorkspaceError(undefined);
    try {
      const session = await api.createSession(origin.agentId);
      indexRevision.current += 1;
      setSessions((items) => [session, ...items]);
      recordTitle(session.id, []);
      updateThread(session.id, () => ({ ...emptyThread, loaded: true }));
      if (selected.current === origin) openSession(session);
      return session;
    } catch (error) {
      setWorkspaceError(errorMessage(error));
    } finally {
      createInFlight.current = false;
      setCreating(false);
    }
  }

  async function send(content: string, options?: RunOptions, instanceId?: string) {
    if (!content.trim() || sending.current || createInFlight.current) return;
    sending.current = true;
    setWorkspaceError(undefined);
    const origin = selected.current;
    let id = origin.sessionId;
    const abort = new AbortController();
    try {
      const context = await captureContext(instanceId);
      id ??= (await createSession(origin))?.id;
      if (!id) return;
      const sessionId = id;
      running.current.add(sessionId);
      const pending: PendingTurn = {
        id: crypto.randomUUID(),
        content,
        reply: "",
        createdAt: new Date(),
        connected: true,
        context,
      };
      updateThread(sessionId, (current) => ({ ...current, pending, error: undefined, loading: false }));

      const run = await api.createRun(sessionId, content, pending.id, options, pending.context);
      await watchRun(run.id, abort.signal, (text, connected, reset) => {
        updateThread(sessionId, (current) => {
          const turn = current.pending;
          if (!turn || turn.id !== pending.id || (!reset && !text && turn.connected === connected)) {
            return current;
          }
          const reply = reset ? "" : turn.reply + text;
          return { ...current, pending: { ...turn, connected, reply } };
        });
      });

      const [{ messages }, session] = await Promise.all([api.messages(sessionId), api.session(sessionId)]);
      recordTitle(sessionId, messages);
      updateThread(sessionId, () => ({ messages, loaded: true, loading: false }));
      indexRevision.current += 1;
      setSessions((items) => [session, ...items.filter((item) => item.id !== sessionId)]);
    } catch (error) {
      if (!id) {
        setWorkspaceError(errorMessage(error));
        return;
      }
      const durable = await api.messages(id).catch(() => undefined);
      if (durable) recordTitle(id, durable.messages);
      updateThread(id, (current) => ({
        ...current,
        messages: durable?.messages ?? current.messages,
        loaded: Boolean(durable) || current.loaded,
        loading: false,
        pending: undefined,
        error: errorMessage(error),
      }));
    } finally {
      abort.abort();
      if (id) {
        running.current.delete(id);
        refreshActiveThread.current?.(id);
      }
      sending.current = false;
    }
  }

  useEffect(() => {
    const abort = new AbortController();
    const active = sessions.filter((item) => item.agent_id === selection.agentId);
    const recent = [...active, ...sessions.filter((item) => item.agent_id !== selection.agentId)].slice(0, 16);
    const candidates = (searchHistory ? sessions : recent).filter((item) => !titleCache.current.has(item.id));
    let next = 0;

    async function indexTitles() {
      while (!abort.signal.aborted && next < candidates.length) {
        const { id } = candidates[next++];
        if (running.current.has(id)) continue;
        try {
          const { messages } = await api.messages(id, abort.signal);
          if (!abort.signal.aborted && !titleCache.current.has(id) && !running.current.has(id)) {
            recordTitle(id, messages);
          }
        } catch {
          // The selected session or a later search can retry a failed history read.
        }
      }
    }

    setIndexingHistory(searchHistory && candidates.length > 0);
    void Promise.all(Array.from({ length: Math.min(candidates.length, 4) }, indexTitles)).then(() => {
      if (!abort.signal.aborted) setIndexingHistory(false);
    });
    return () => abort.abort();
  }, [selection.agentId, sessions, searchHistory, recordTitle]);

  const agent = agents.find((item) => item.id === selection.agentId);
  const session = sessions.find((item) => item.id === selection.sessionId);
  const thread = session ? threads[session.id] ?? emptyThread : emptyThread;

  return {
    agents, agent, sessions, session, threads, thread, loading, creating, bootstrapError, workspaceError,
    titles, indexingHistory, managedDefault, discoveryPending,
    running: Object.values(threads).some((item) => Boolean(item.pending)),
    retry: () => setRefresh((value) => value + 1),
    openSession, selectAgent, createSession, send,
  };
}
