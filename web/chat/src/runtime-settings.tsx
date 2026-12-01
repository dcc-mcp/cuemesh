import { useEffect, useState } from "react";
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

  useEffect(() => {
    if (!open) return;
    const controller = new AbortController();
    setError(undefined);
    setCatalog(undefined);
    let timer: number;
    async function refreshRuntimes() {
      try {
        const runtimes = await api.runtimes(controller.signal);
        if (controller.signal.aborted) return;
        setCatalog(runtimes);
        if (runtimes.discovery_pending) timer = window.setTimeout(refreshRuntimes, 350);
      } catch (reason) {
        if (!controller.signal.aborted) setError(errorMessage(reason));
      }
    }
    void refreshRuntimes();
    void api.preferences().then((settings) => {
      if (!controller.signal.aborted) setPreference(settings);
    }).catch((reason: unknown) => {
      if (!controller.signal.aborted) setError(errorMessage(reason));
    });
    return () => { controller.abort(); window.clearTimeout(timer); };
  }, [open]);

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
  const otherCommands = catalog?.installed_commands?.filter((item) => !detected.some((runtime) => runtime.id === item.id)) ?? [];
  return (
    <details className="runtime-settings" onToggle={(event) => setOpen(event.currentTarget.open)}>
      <summary>运行时设置</summary>
      {open && <div className="runtime-settings-panel">
        {error && <p role="alert">{error}</p>}
        {!catalog && !error && <p role="status">正在检查 CueMesh 服务主机…</p>}
        {catalog && <>
          <p>检测位置 · CueMesh 服务主机</p>
          {detected.length > 0 ? (
            <ul>{detected.map((runtime) => <li key={runtime.id}><span>{runtime.name}</span> {availability[runtime.availability]}</li>)}</ul>
          ) : (
            <ul>{catalog.runtimes.map((item) => <li key={item.agent_id}><span>{item.name ?? item.agent_id}</span> {item.entrypoints.acp?.available ? "入口已配置" : "入口不可用"}</li>)}</ul>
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
