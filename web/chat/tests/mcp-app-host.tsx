import { createRoot } from "react-dom/client";
import { AgentMcpApp, type AgentMcpAppProps } from "@auroraview/agent-ui";

type Resources = Awaited<ReturnType<AgentMcpAppProps["readResource"]>>;
type ToolResult = Awaited<ReturnType<NonNullable<AgentMcpAppProps["callTool"]>>>;

let id = 0;
async function mcp<T>(method: string, params = {}, notification = false): Promise<T> {
  const response = await fetch("/mcp-fixture", {
    method: "POST",
    headers: {
      "Content-Type": "application/json", Accept: "application/json, text/event-stream",
      "MCP-Protocol-Version": "2025-11-25",
    },
    body: JSON.stringify({ jsonrpc: "2.0", id: notification ? undefined : ++id, method, params }),
  });
  if (!response.ok) throw new Error(`MCP returned HTTP ${response.status}`);
  if (notification) return undefined as T;
  const message = await response.json();
  if (message.error) throw new Error(message.error.message);
  return message.result;
}

const root = createRoot(document.getElementById("root")!);
async function mount() {
  const session = new URLSearchParams(location.search).get("session");
  if (!session || !/^ses_[0-9a-f]+$/.test(session)) throw new Error("Missing fixture session");
  const connection = new URLSearchParams(location.search).get("connection");
  if (!connection || !/^[0-9a-f]+$/.test(connection)) throw new Error("Missing fixture connection");
  const response = await fetch(`/api/v1/connections/${connection}`);
  if (!response.ok) throw new Error("Fixture connection could not be read");
  const binding = await response.json();
  if (!binding.enabled || binding.agent_id !== "fixture-studio" || binding.plugin_id !== "fixture-app") {
    throw new Error("Fixture connection is not enabled for the Studio agent");
  }
  await mcp("initialize", {
    protocolVersion: "2025-11-25",
    capabilities: {extensions: {"io.modelcontextprotocol/ui": {mimeTypes: ["text/html;profile=mcp-app"]}}},
    clientInfo: {name: "CueMesh E2E host", version: "1.0.0"},
  });
  await mcp("notifications/initialized", {}, true);
  const result = await mcp<{tools: {name: string; _meta?: {ui?: {resourceUri: string}}}[]}>("tools/list");
  const tool = result.tools.find(({name}) => name === "fixture_echo");
  const uri = tool?._meta?.ui?.resourceUri;
  if (!tool || !uri?.startsWith("ui://")) throw new Error("The MCP tool did not declare a UI resource");
  const sandboxUrl = new URL("/mcp-app-sandbox.html", location.origin);
  root.render(<AgentMcpApp
    toolName={tool.name}
    resourceUri={uri}
    sandboxUrl={sandboxUrl}
    readResource={({uri}) => mcp<Resources>("resources/read", {uri})}
    callTool={async ({name, arguments: args}) => {
      if (name !== tool.name || args?.value !== "clicked" || Object.keys(args).length !== 1) {
        throw new Error("Tool call outside the fixture binding");
      }
      const result = await mcp<ToolResult>("tools/call", {name, arguments: args});
      const message = result.structuredContent?.message;
      if (result.isError || typeof message !== "string") throw new Error("Missing fixture reply");
      const persisted = await fetch(`/api/v1/sessions/${session}/messages`, {
        method: "POST",
        headers: {"Content-Type": "application/json"},
        body: JSON.stringify({
          role: "user", content: message,
          context: {kind: "runtime", app: "mcp-app-fixture", attrs: {item: uri}},
        }),
      });
      if (!persisted.ok) throw new Error(`Session write returned HTTP ${persisted.status}`);
      return result;
    }}
  />);
}
void mount().catch((error: Error) => root.render(<p role="alert">{error.message}</p>));
