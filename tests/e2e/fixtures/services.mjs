import { createServer } from "node:http";
import { readFile } from "node:fs/promises";

const role = process.argv[2];
if (!["apps", "dcc"].includes(role)) throw new Error("Expected apps or dcc role");
const instanceId = "11111111-1111-4111-8111-111111111111";
const short = instanceId.slice(0, 8);
const uri = "ui://fixture/echo";
const toolName = "fixture_echo";
const mimeType = "text/html;profile=mcp-app";
let reads = 0;
let calls = 0;
let writes = 0;
const instance = {
  instance_id: instanceId, instance_short: short, display_id: "blender-fixture",
  dcc_type: "blender", status: "available", stale: false, host: "dcc",
  version: "5.1.1", documents: ["fixture.blend"], lifecycle: {instance_type: "gui"},
};

function reply(response, status, value) {
  response.writeHead(status, { "content-type": "application/json" });
  response.end(JSON.stringify(value));
}

async function apps(url, request, response) {
  if (request.method === "GET" && url === "/catalog") {
    response.writeHead(200, {"content-type": "application/json"});
    response.end(await readFile(new URL("./catalog.json", import.meta.url)));
    return;
  }
  if (request.method === "GET" && url === "/counts") return reply(response, 200, {reads, calls});
  if (request.method !== "POST" || url !== "/mcp") return reply(response, 404, {});
  const {id, method, params} = await body(request);
  if (method === "notifications/initialized") {
    response.writeHead(202);
    response.end();
    return;
  }
  const send = (result) => reply(response, 200, {jsonrpc: "2.0", id, result});
  switch (method) {
    case "initialize":
      return send({protocolVersion: "2025-11-25", capabilities: {tools: {}, resources: {}},
        serverInfo: {name: "fixture-app", version: "1.0.0"}});
    case "tools/list":
      return send({tools: [{name: toolName, description: "Echo a test click",
        inputSchema: {type: "object", properties: {value: {enum: ["clicked"]}}, required: ["value"]},
        _meta: {ui: {resourceUri: uri}}}]});
    case "resources/read":
      if (params?.uri !== uri) break;
      reads++;
      return send({contents: [{uri, mimeType, text: await readFile(new URL("./app.html", import.meta.url), "utf8")}]});
    case "tools/call":
      if (params?.name !== toolName || params.arguments?.value !== "clicked") break;
      calls++;
      return send({content: [{type: "text", text: "fixture-app-result"}],
        structuredContent: {message: "fixture-app-result"}});
  }
  reply(response, 200, {jsonrpc: "2.0", id, error: {code: -32602, message: "Unknown fixture request"}});
}

async function body(request) {
  let payload = "";
  for await (const chunk of request) {
    payload += chunk;
    if (payload.length > 128 * 1024) throw new Error("Fixture request too large");
  }
  return JSON.parse(payload);
}

async function dcc(url, request, response) {
  if (request.method === "GET") {
    if (url === "/v1/instances") return reply(response, 200, {instances: [instance]});
    if (url === "/counts") return reply(response, 200, {writes});
  }
  if (request.method === "POST") {
    const input = await body(request);
    if (url === "/v1/load_skill" && input.instance_id === instanceId) {
      return reply(response, 200, {loaded: true});
    }
    if (url === "/v1/call") {
      let context = {};
      switch (input.tool_slug) {
        case `blender.${short}.dcc_diagnostics__get_instance_info`: break;
        case `blender.${short}.blender_scene__list_objects`: context = {objects: writes ? [{name: "FixtureCube"}] : []}; break;
        case `blender.${short}.blender_objects__create_object`:
          if (input.arguments?.name !== "FixtureCube") return reply(response, 400, {});
          writes++;
          context = {object_name: input.arguments.name};
          break;
        default: return reply(response, 404, {error: "unexpected tool"});
      }
      return reply(response, 200, {request_id: `dcc-fixture-${writes}`,
        _meta: {dcc: {instance_id: instanceId}}, output: {success: true, context}});
    }
  }
  reply(response, 404, {});
}

createServer(async (request, response) => {
  try {
    if (request.url === "/health") return reply(response, 200, {role});
    return await (role === "apps" ? apps : dcc)(request.url, request, response);
  } catch (error) {
    reply(response, 400, {error: error.message});
  }
}).listen(8090, "0.0.0.0");
