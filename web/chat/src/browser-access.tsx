import { useCallback, useEffect, useState, type FormEvent, type ReactNode } from "react";
import { LogOut } from "lucide-react";

interface Access {
  authorized: boolean;
  signed_in: boolean;
}

const authPath = "/api/v1/web-auth";

export function BrowserAccess({ children }: { children: (action?: ReactNode) => ReactNode }) {
  const [access, setAccess] = useState<Access>();
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const refresh = useCallback(async () => {
    const response = await fetch(authPath, { cache: "no-store" });
    if (!response.ok) throw new Error("无法连接 CueMesh");
    const status: Access = await response.json();
    setAccess(status);
    return status;
  }, []);

  useEffect(() => {
    const check = () => void refresh().catch(() => setError("无法连接 CueMesh"));
    check();
    window.addEventListener("cuemesh:unauthorized", check);
    return () => window.removeEventListener("cuemesh:unauthorized", check);
  }, [refresh]);

  async function changeAccess(method: "POST" | "DELETE", token?: string) {
    setBusy(true);
    setError("");
    try {
      const response = await fetch(authPath, {
        method,
        headers: token ? { Authorization: `Bearer ${token}` } : {},
      });
      if (response.status === 401) throw new Error("CueMesh 令牌无效");
      if (!response.ok) throw new Error("无法更新登录状态");
      if (!(await refresh()).authorized && method === "POST") {
        throw new Error("浏览器未保存登录状态。请使用 HTTPS 或本机地址。");
      }
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : "无法连接 CueMesh");
    } finally {
      setBusy(false);
    }
  }

  function signIn(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const token = String(new FormData(event.currentTarget).get("token") || "").trim();
    event.currentTarget.reset();
    if (token) void changeAccess("POST", token);
  }

  if (access?.authorized) return children(access.signed_in ? <>
      {error && <span role="alert">{error}</span>}
      <button className="icon-button" type="button" title="退出登录" aria-label="退出登录"
        onClick={() => void changeAccess("DELETE")} disabled={busy}>
        <LogOut size={16} aria-hidden="true" />
      </button>
    </> : undefined);

  return <main className="browser-access">
    <section>
      <h1>CueMesh Chat</h1>
      {access ? window.isSecureContext ? <form onSubmit={signIn}>
        <label htmlFor="cuemesh-token">CueMesh 访问令牌</label>
        <input id="cuemesh-token" name="token" type="password" autoComplete="off" required />
        <button disabled={busy} type="submit">连接</button>
      </form> : <p role="alert">请使用 HTTPS 或本机地址登录 CueMesh。</p>
        : error ? <button type="button" onClick={() => window.location.reload()}>重试</button>
        : <p role="status">正在连接 CueMesh…</p>}
      {error && <p role="alert">{error}</p>}
    </section>
  </main>;
}
