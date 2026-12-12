import { useEffect, useRef, useState } from "react";
import { api, errorMessage, type Agent, type Runtimes, type RuntimeStatus } from "./api";

const availability: Record<RuntimeStatus["availability"], string> = {
  available: "可对话",
  checking: "正在验证",
  needs_login: "需要登录",
  needs_configuration: "需要配置或升级",
  needs_verification: "等待运行时确认",
  unavailable: "无法启动",
  missing: "未安装",
};

export function RuntimeSettings({ agents, onSaved }: { agents: Agent[]; onSaved: () => void }) {
  const [open, setOpen] = useState(false);
  const [catalog, setCatalog] = useState<Runtimes>();
  const [preference, setPreference] = useState<Awaited<ReturnType<typeof api.preferences>>>();
  const [error, setError] = useState<string>();
  const [saving, setSaving] = useState(false);
  const [refreshNonce, setRefreshNonce] = useState(0);
  const [refreshing, setRefreshing] = useState(false);
  const onSavedRef = useRef(onSaved);
  onSavedRef.current = onSaved;

  useEffect(() => {
    if (!open) return;
    const controller = new AbortController();
    const isManualRefresh = refreshNonce > 0;
    setError(undefined);
    if (!isManualRefresh) setCatalog(undefined);
    setRefreshing(isManualRefresh);
    let timer: number;
    async function refreshRuntimes(forceRefresh: boolean) {
      try {
        const runtimes = await api.runtimes(controller.signal, forceRefresh);
        if (controller.signal.aborted) return;
        setCatalog(runtimes);
        if (runtimes.discovery_pending) {
          setRefreshing(true);
          timer = window.setTimeout(() => void refreshRuntimes(false), 350);
        } else {
          setRefreshing(false);
          if (isManualRefresh) onSavedRef.current();
        }
      } catch (reason) {
        if (!controller.signal.aborted) {
          setError(errorMessage(reason));
          setRefreshing(false);
        }
      }
    }
    void refreshRuntimes(isManualRefresh);
    void api.preferences().then((settings) => {
      if (!controller.signal.aborted) setPreference(settings);
    }).catch((reason: unknown) => {
      if (!controller.signal.aborted) setError(errorMessage(reason));
    });
    return () => { controller.abort(); window.clearTimeout(timer); };
  }, [open, refreshNonce]);

  async function changeDefault(id: string) {
    if (!preference?.revision) return;
    setSaving(true);
    setError(undefined);
    try {
      await api.setDefaultAgent(id, preference.revision);
      setPreference(await api.preferences());
      onSaved();
    } catch (reason) {
      setError(errorMessage(reason));
      try {
        setPreference(await api.preferences());
      } catch {
        // Keep the original error visible.
      }
    } finally {
      setSaving(false);
    }
  }

  const detected = catalog?.local_discovery?.runtimes ?? [];
  const activeRuntimes = detected.filter((runtime) => runtime.availability !== "missing");
  const missingRuntimes = detected.filter((runtime) => runtime.availability === "missing");
  const otherCommands = catalog?.installed_commands?.filter((item) => !detected.some((runtime) => runtime.id === item.id)) ?? [];
  return (
    <details className="runtime-settings" onToggle={(event) => {
      const isOpen = event.currentTarget.open;
      setOpen(isOpen);
      if (!isOpen) setRefreshNonce(0);
    }}>
      <summary>运行时设置</summary>
      {open && <div className="runtime-settings-panel">
        {error && <p role="alert">{error}</p>}
        {!catalog && !error && <p role="status">正在检查 CueMesh 服务主机…</p>}
        {catalog && <>
          <div className="runtime-settings-header">
            <span>检测位置 · CueMesh 服务主机</span>
            <button
              type="button"
              className="runtime-refresh-btn"
              disabled={refreshing}
              onClick={() => setRefreshNonce((n) => n + 1)}
            >
              {refreshing ? "检测中…" : "重新检测"}
            </button>
          </div>
          {detected.length > 0 ? (
            <>
              {activeRuntimes.length > 0 ? (
                <ul>{activeRuntimes.map((runtime) => <li key={runtime.id}><span>{runtime.name}</span> {availability[runtime.availability]}</li>)}</ul>
              ) : (
                <p className="runtime-empty-hint">未检测到已安装的本地 CLI 运行时</p>
              )}
              {missingRuntimes.length > 0 && (
                <details className="runtime-missing-group">
                  <summary>未安装（{missingRuntimes.length}）</summary>
                  <ul>{missingRuntimes.map((runtime) => <li key={runtime.id}><span>{runtime.name}</span> {availability[runtime.availability]}</li>)}</ul>
                </details>
              )}
            </>
          ) : (
            <ul>{catalog.runtimes.map((item) => <li key={item.agent_id}><span>{item.name ?? item.agent_id}</span> {Object.values(item.entrypoints).some((ep) => ep.available) ? "入口已配置" : "入口不可用"}</li>)}</ul>
          )}
          {otherCommands.length > 0 && <p>其他已检测命令 · {otherCommands.map((item) => item.name).join("、")}</p>}
          {preference?.revision && <label>新会话默认 Agent
            <select value={preference.defaultAgentId} disabled={saving} onChange={(event) => void changeDefault(event.target.value)}>
              <option value="">自动选择</option>
              {agents.map((agent) => <option key={agent.id} value={agent.id}>{agent.name ?? agent.id}</option>)}
            </select>
          </label>}
        </>}
      </div>}
    </details>
  );
}
