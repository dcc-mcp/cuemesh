import { useEffect, useRef, useState } from "react";
import { api, errorMessage } from "./api";

export interface ViewportTarget {
  id: string;
  app: string;
  label: string;
  instance_type?: "gui" | "standalone" | null;
}

export function ViewportPreview({ agentId, target }: { agentId: string; target?: ViewportTarget }) {
  const [image, setImage] = useState("");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const request = useRef<AbortController>(undefined);
  const url = useRef("");
  useEffect(() => () => {
    request.current?.abort();
    if (url.current) URL.revokeObjectURL(url.current);
  }, []);

  async function capture() {
    if (!target || request.current) return;
    const abort = new AbortController();
    request.current = abort;
    setLoading(true);
    setError("");
    try {
      const frame = await api.viewport(agentId, target.id, abort.signal);
      if (abort.signal.aborted) return;
      const next = URL.createObjectURL(frame);
      if (url.current) URL.revokeObjectURL(url.current);
      url.current = next;
      setImage(next);
    } catch (cause) {
      if (!abort.signal.aborted) setError(errorMessage(cause));
    } finally {
      request.current = undefined;
      if (!abort.signal.aborted) setLoading(false);
    }
  }

  return <section className="viewport-preview" aria-label="DCC 视口">
    <h3>DCC 视口</h3>
    {target && target.instance_type !== "standalone" && (target.app === "blender" || target.app === "maya") ? <>
      <small>{target.label}</small>
      {image && <img src={image} decoding="async" alt={`${target.label} 视口`} />}
      <button type="button" className="text-button" onClick={() => void capture()} disabled={loading}>
        {loading ? "正在获取画面…" : image ? "刷新视口画面" : "获取视口画面"}
      </button>
    </> : <small>{target?.instance_type === "standalone" ? "当前是 Standalone 实例，请选择 GUI 实例查看视口。"
      : target ? `${target.label} 暂无可用的视口捕获` : "使用 @ 选择一个 DCC 实例。"}</small>}
    {error && <p role="alert">{error}</p>}
  </section>;
}
