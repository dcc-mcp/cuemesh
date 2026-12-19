// Disposable HTTP fixture for exercising the built chat without an external runtime.
import { createServer } from "node:http";
import { readFile } from "node:fs/promises";
import { resolve, extname } from "node:path";

const root = resolve(process.argv[2] ?? "dist");
const agent = { id: "fixture", name: "Live updates", type: "generic", available: true, can_chat: true, capabilities: {} };
const sessions = [{ id: "session", agent_id: agent.id, status: "active", created_at: new Date().toISOString(), updated_at: new Date().toISOString() }];
const messages = new Map([["session", [
  { id: "hello", session_id: "session", role: "user", content: "Show live updates", created_at: new Date().toISOString() },
  { id: "reply", session_id: "session", role: "assistant", content: "Updates merge while this tab is hidden and refresh once when it becomes visible.", created_at: new Date().toISOString() },
]]]);
const clients = new Map();
const counts = { messages: 0, sessions: 0 };
const mime = { ".html": "text/html", ".js": "text/javascript", ".css": "text/css", ".svg": "image/svg+xml", ".png": "image/png", ".woff2": "font/woff2", ".ico": "image/x-icon" };

createServer(async (request, response) => {
  const path = new URL(request.url, "http://fixture").pathname;
  const json = (value) => { response.setHeader("content-type", "application/json"); response.end(JSON.stringify(value)); };
  const sse = () => {
    response.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-cache" });
    response.write('event: live.config\ndata: {"keepalive_ms":15000}\n\n');
  };
  if (path === "/counts") return json(counts);
  if (path === "/api/v1/web-auth") return json({ authorized: true, signed_in: false });
  if (path === "/api/v1/agents") return json({ agents: [agent] });
  if (path === "/api/v1/agents/fixture/run-options") return json({ agent_id: agent.id, models: [], tiers: [], efforts: [] });
  if (path === "/api/v1/runtimes") return json({ runtimes: [], installed_commands: [], local_discovery: { runtimes: [] } });
  if (path === "/api/v1/settings/preferences") return json({ default_agent_id: "fixture" });
  if (path === "/api/v1/dcc/instances") return json({ instances: [] });
  if (path === "/api/v1/sessions") {
    if (request.method === "POST") {
      const session = { ...sessions[0], id: crypto.randomUUID() };
      sessions.unshift(session); messages.set(session.id, []);
      return json(session);
    }
    counts.sessions++; return json({ sessions });
  }
  const sessionPath = path.match(/^\/api\/v1\/sessions\/([^/]+)(?:\/(messages|events|runs))?$/);
  if (sessionPath) {
    const [, id, action] = sessionPath;
    if (action === "messages") { counts.messages++; return json({ messages: messages.get(id) ?? [], event_cursor: -1 }); }
    if (action === "events") {
      sse();
      const set = clients.get(id) ?? new Set(); clients.set(id, set); set.add(response);
      request.on("close", () => set.delete(response)); return;
    }
    if (action === "runs") {
      const chunks = []; for await (const chunk of request) chunks.push(chunk);
      const input = JSON.parse(Buffer.concat(chunks));
      const history = messages.get(id) ?? [];
      history.push({ id: crypto.randomUUID(), session_id: id, role: "user", content: input.content, created_at: new Date().toISOString() });
      history.push({ id: crypto.randomUUID(), session_id: id, role: "assistant", content: "Fixture turn completed.", created_at: new Date().toISOString() });
      messages.set(id, history);
      for (const client of clients.get(id) ?? []) client.write('event: session.imported\ndata: {}\n\n');
      return json({ id: "run", session_id: id, status: "running" });
    }
    return json(sessions.find((session) => session.id === id) ?? sessions[0]);
  }
  if (path === "/api/v1/runs/run/events") {
    sse(); response.end('event: prompt.delta\ndata: {"delta":"Fixture turn completed."}\n\nevent: prompt.completed\ndata: {}\n\n'); return;
  }
  if (path.startsWith("/api/")) { console.error("Unknown fixture API", path); response.statusCode = 404; return json({ error: "Unknown fixture API" }); }
  const file = resolve(root, "." + (path === "/" ? "/index.html" : path));
  if (!file.startsWith(root + "/") && !file.startsWith(root + "\\")) { response.writeHead(400); return response.end(); }
  try {
    const data = await readFile(file);
    response.setHeader("content-type", mime[extname(file)] ?? "application/octet-stream"); response.end(data);
  } catch { response.writeHead(404); response.end(); }
}).listen(7510, "0.0.0.0", () => console.log("Live update fixture ready"));
