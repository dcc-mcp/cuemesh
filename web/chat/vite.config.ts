import { defineConfig, loadEnv } from "vite";
import react from "@vitejs/plugin-react";

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), "CUEMESH_");
  const target = new URL(env.CUEMESH_API_URL || "http://127.0.0.1:7474");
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
    plugins: [react()],
    server: { host: "127.0.0.1", proxy },
    preview: { host: "127.0.0.1", port: 7510, strictPort: true, proxy },
  };
});
