import { useEffect, useState } from "react";
import { api, errorMessage, type DccInstance, type DccSkill } from "./api";

export function DccTools({ target, label }: { target?: DccInstance; label: string }) {
  const [open, setOpen] = useState(false);
  const [skills, setSkills] = useState<DccSkill[]>();
  const [filter, setFilter] = useState("");
  const [loadingSkill, setLoadingSkill] = useState("");
  const [error, setError] = useState("");
  const [revision, setRevision] = useState(0);
  const id = target?.id;

  useEffect(() => {
    if (!id || !open) return;
    const controller = new AbortController();
    setSkills(undefined);
    setError("");
    api.dccSkills(id, controller.signal)
      .then((result) => setSkills(result.skills))
      .catch((cause: unknown) => { if (!controller.signal.aborted) setError(errorMessage(cause)); });
    return () => controller.abort();
  }, [id, open, revision]);

  async function load(name: string) {
    if (!id || loadingSkill) return;
    setLoadingSkill(name);
    setError("");
    try {
      await api.loadDccSkill(id, name);
      setRevision((current) => current + 1);
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setLoadingSkill("");
    }
  }

  if (!target) return <span className="dcc-scope">{label}</span>;
  const matches = skills?.filter(({ name }) => name.toLowerCase().includes(filter.trim().toLowerCase()));
  return <details className="dcc-tools" onToggle={(event) => setOpen(event.currentTarget.open)}>
    <summary title={target.label}>{label} · MCP</summary>
    <div className="dcc-tools-panel">
      <strong>{target.label}</strong>
      <input type="search" aria-label="查找 DCC Skill" placeholder="查找 Skill" value={filter}
        onChange={(event) => setFilter(event.target.value)} />
      {error && <p role="alert">{error}</p>}
      {!skills && !error && <p role="status">正在读取 Skill…</p>}
      {matches && matches.length === 0 && <p>没有匹配的 Skill</p>}
      <ul>{matches?.map(({ name, loaded, tool_count }) => <li key={name}>
        <span>{name} <small>{tool_count} 个工具</small></span>
        {loaded ? <small>已加载</small> : <button type="button" disabled={Boolean(loadingSkill)}
          onClick={() => void load(name)}>{loadingSkill === name ? "加载中…" : "加载"}</button>}
      </li>)}</ul>
    </div>
  </details>;
}
