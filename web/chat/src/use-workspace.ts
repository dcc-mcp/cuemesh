import { useCallback, useEffect, useRef, useState } from "react";
import { api, errorMessage, watchRun, type Agent, type Message, type Session } from "./api";

export interface PendingTurn {
  id: string;
  content: string;
  reply: string;
  createdAt: Date;
  connected: boolean;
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
const selectionKey = "cuemesh-chat.session";

export function messageTitle(messages: Message[]) {
  return messages.find((message) => message.role === "user")?.content.trim().replace(/\s+/g, " ") || null;
}

export function useWorkspace(searchHistory: boolean) {
  const [agents, setAgents] = useState<Agent[]>([]);
  const [sessions, setSessions] = useState<Session[]>([]);
  const [selection, setSelection] = useState<Selection>({});
  const [threads, setThreads] = useState<Record<string, Thread>>({});
  const [titles, setTitles] = useState<Record<string, string | null>>({});
  const [indexingHistory, setIndexingHistory] = useState(false);
  const titleCache = useRef(new Map<string, string | null>());
  const [loading, setLoading] = useState(true);
  const [bootstrapError, setBootstrapError] = useState<string>();
  const [workspaceError, setWorkspaceError] = useState<string>();
  const [refresh, setRefresh] = useState(0);
  const [creating, setCreating] = useState(false);
  const selected = useRef<Selection>({});
  const running = useRef(new Set<string>());
  const createInFlight = useRef(false);
  const sending = useRef(false);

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
  }, []);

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
        const session = visible.find((item) => item.id === stored) ?? visible[0];
        const agent = agentData.agents.find((item) => item.capabilities.acp === "supported")
          ?? agentData.agents[0];
        select({ agentId: session?.agent_id ?? agent?.id, sessionId: session?.id });
      })
      .catch((error: unknown) => {
        if (!abort.signal.aborted) setBootstrapError(errorMessage(error));
      })
      .finally(() => {
        if (!abort.signal.aborted) setLoading(false);
      });

    return () => abort.abort();
  }, [refresh, select]);

  useEffect(() => {
    const id = selection.sessionId;
    if (!id || running.current.has(id)) return;
    const abort = new AbortController();
    updateThread(id, (current) => ({ ...current, loading: true, error: undefined }));
    api.messages(id, abort.signal)
      .then(({ messages }) => {
        if (!abort.signal.aborted && !running.current.has(id)) {
          recordTitle(id, messages);
          updateThread(id, (current) => ({ ...current, messages, loaded: true, loading: false }));
        }
      })
      .catch((error: unknown) => {
        if (!abort.signal.aborted) {
          updateThread(id, (current) => ({ ...current, loading: false, error: errorMessage(error) }));
        }
      });
    return () => abort.abort();
  }, [selection.sessionId, refresh, recordTitle, updateThread]);

  function openSession(session: Session) {
    select({ agentId: session.agent_id, sessionId: session.id });
  }

  function selectAgent(id: string) {
    const session = sessions.find((item) => item.agent_id === id);
    select({ agentId: id, sessionId: session?.id });
  }

  async function createSession(): Promise<Session | undefined> {
    const origin = selected.current;
    if (!origin.agentId || createInFlight.current) return;
    createInFlight.current = true;
    setCreating(true);
    setWorkspaceError(undefined);
    try {
      const session = await api.createSession(origin.agentId);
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

  async function send(content: string) {
    if (!content.trim() || sending.current || createInFlight.current) return;
    sending.current = true;
    let id = selected.current.sessionId;
    const abort = new AbortController();
    try {
      id ??= (await createSession())?.id;
      if (!id) return;
      const sessionId = id;
      running.current.add(sessionId);
      const pending: PendingTurn = {
        id: crypto.randomUUID(),
        content,
        reply: "",
        createdAt: new Date(),
        connected: true,
      };
      updateThread(sessionId, (current) => ({ ...current, pending, error: undefined, loading: false }));

      const run = await api.createRun(sessionId, content, pending.id);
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
      setSessions((items) => [session, ...items.filter((item) => item.id !== sessionId)]);
    } catch (error) {
      if (!id) return;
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
      if (id) running.current.delete(id);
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
    titles, indexingHistory,
    running: Object.values(threads).some((item) => Boolean(item.pending)),
    retry: () => setRefresh((value) => value + 1),
    openSession, selectAgent, createSession, send,
  };
}
