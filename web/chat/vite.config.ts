import { defineConfig, loadEnv } from "vite";
import react from "@vitejs/plugin-react";
import { readFile } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";

async function discoverLocal(env: Record<string, string>) {
  const fallback = "http://127.0.0.1:7474";
  try {
    const path = join(env.CUEMESH_HOME || join(homedir(), ".cuemesh"), "run", "cuemesh.endpoint.json");
    const record = JSON.parse(await readFile(path, "utf8"));
    if (record?.product !== "CueMesh" || typeof record.bind !== "string" || !Number.isInteger(record.pid) || record.pid < 1) return fallback;
    const target = new URL(`http://${record.bind}`);
    if (!/^(127(?:\.\d{1,3}){3}|\[::1\])$/.test(target.hostname) || target.username || target.password || target.pathname !== "/" || target.search || target.hash) return fallback;
    const headers = env.CUEMESH_API_TOKEN ? { Authorization: `Bearer ${env.CUEMESH_API_TOKEN}` } : undefined;
    const check = async (route: string) => {
      const response = await fetch(new URL(`/api/v1/${route}`, target), { headers, redirect: "error", signal: AbortSignal.timeout(2000) });
      return response.ok ? response.json() : null;
    };
    const runtime = await check("runtime");
    if (runtime?.product === "CueMesh" && runtime.api_version === "v1" && (await check("daemon/status"))?.pid === record.pid) return target.origin;
  } catch { /* The discovery record may be absent or stale. */ }
  return fallback;
}

export default defineConfig(async ({ command, mode }) => {
  const env = loadEnv(mode, process.cwd(), "CUEMESH_");
  const base = env.CUEMESH_API_URL || (command === "serve" ? await discoverLocal(env) : "http://127.0.0.1:7474");
  const target = new URL(base);
  if (!["http:", "https:"].includes(target.protocol) || target.username || target.password) {
    throw new Error("CUEMESH_API_URL must be an HTTP(S) URL without credentials");
  }

  const proxy = {
    "/api/v1": {
      target: target.origin,
      changeOrigin: true,
      headers: env.CUEMESH_API_TOKEN
        ? { Authorization: `Bearer ${env.CUEMESH_API_TOKEN}` }
        : undefined,
    },
  };

  return {
    base: "./",
    plugins: [react()],
    server: { host: "127.0.0.1", proxy },
    preview: { host: "127.0.0.1", port: 7510, strictPort: true, proxy },
  };
});
