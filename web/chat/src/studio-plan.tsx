import { useEffect, useMemo, useState } from "react";
import { AgentMcpApp, type AgentMcpAppProps } from "@auroraview/agent-ui";
import { api, errorMessage, type DccPlanStep, type DccProposal } from "./api";
import previewHtml from "./dcc-plan-preview.html?raw";

const previewUri = "ui://cuemesh/dcc-plan-preview";
const previewContext = { theme: "dark" as const, locale: "zh-CN" };
const readPreview: AgentMcpAppProps["readResource"] = async ({ uri }) => ({
  contents: [{ uri, text: previewHtml, mimeType: "text/html;profile=mcp-app" }],
});

const steps: Record<string, string> = {
  create: "创建对象", move: "移动", scale: "缩放", keyframe: "插入关键帧", frame: "定位帧", bevel: "倒角",
};

function parameters(step: DccPlanStep) {
  return [
    step.shape,
    step.size === undefined ? undefined : `尺寸 ${step.size}`,
    step.location && `XYZ ${step.location.join(" / ")}`,
    step.scale && `比例 ${step.scale.join(" / ")}`,
    step.frame === undefined ? undefined : `第 ${step.frame} 帧`,
    step.channel,
    step.width === undefined ? undefined : `宽度 ${step.width}`,
    step.segments === undefined ? undefined : `${step.segments} 段`,
  ].filter(Boolean).join(" · ");
}

export function StudioPlan({ sessionId, messageId, busy, onRunning }: {
  sessionId: string;
  messageId: string;
  busy: boolean;
  onRunning: (running: boolean) => void;
}) {
  const [proposal, setProposal] = useState<DccProposal>();
  const [approving, setApproving] = useState(false);
  const [error, setError] = useState("");
  const [refresh, setRefresh] = useState(0);
  const [previewOpen, setPreviewOpen] = useState(false);

  useEffect(() => {
    const abort = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    async function read() {
      try {
        const result = await api.dccPlan(sessionId, abort.signal);
        if (abort.signal.aborted) return;
        setProposal((current) => {
          if (result.message_id !== messageId) return undefined;
          if (current?.message_id !== messageId) return result;
          const before = current.execution;
          const after = result.execution;
          if (before?.status === after?.status && before?.completed_steps === after?.completed_steps &&
            before?.error === after?.error) return current;
          return { ...current, execution: after };
        });
        if (result.message_id === messageId && (!result.execution || result.execution.status === "running")) {
          timer = setTimeout(() => void read(), 1500);
        }
      } catch (cause) {
        if (!abort.signal.aborted) setError(errorMessage(cause));
      }
    }
    void read();
    return () => { abort.abort(); clearTimeout(timer); };
  }, [sessionId, messageId, refresh]);

  const instance = proposal?.context?.attrs?.gateway_session;
  const label = proposal?.context?.attrs?.display_id;
  const execution = proposal?.execution;
  const plan = proposal?.plan;
  const sandboxUrl = useMemo(() => new URL("mcp-app-sandbox.html", window.location.href), []);
  const previewData = useMemo<AgentMcpAppProps["toolResult"]>(() => plan ? {
    content: [], structuredContent: { steps: plan.steps },
  } : undefined, [plan]);
  const app = proposal?.context?.app;
  const host = app === "maya" ? "Maya" : app === "blender" ? "Blender" : app;

  useEffect(() => {
    onRunning(approving || execution?.status === "running");
    return () => onRunning(false);
  }, [approving, execution?.status, onRunning]);

  async function approve() {
    if (typeof instance !== "string" || busy || approving || execution) return;
    setApproving(true);
    setError("");
    try {
      const receipt = await api.approveDccPlan(sessionId, messageId, instance);
      setProposal((current) => current && { ...current, execution: receipt });
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setApproving(false);
      setRefresh((current) => current + 1);
    }
  }

  if (!plan) return error ? <p role="alert">{error}</p> : null;
  return <section className="studio-plan" aria-label="DCC 操作计划">
    <h2>{host} 操作计划</h2>
    {typeof label === "string" && <small>{label}</small>}
    <p>{plan.summary}</p>
    {plan.steps.some((step) => step.action === "create" && ["cube", "sphere"].includes(step.shape ?? "")) &&
      <details onToggle={(event) => setPreviewOpen(event.currentTarget.open)}>
        <summary>预览计划对象</summary>
        {previewOpen && <AgentMcpApp toolName="preview_dcc_plan" resourceUri={previewUri} sandboxUrl={sandboxUrl}
          readResource={readPreview} toolResult={previewData} hostContext={previewContext}
          renderError={() => <p role="status">模型预览暂时不可用。</p>} />}
      </details>}
    <details><summary>{plan.steps.length} 项操作</summary><ol>{plan.steps.map((step, index) => <li key={index}>
      <strong>{steps[step.action] ?? step.action} {step.name}</strong>
      <small>{parameters(step)}</small>
    </li>)}</ol></details>
    {execution
      ? <p role="status">
        {execution.status === "completed" ? "执行完成" : execution.status === "failed" ? "执行失败" : "执行中…"}
        {" · "}{execution.completed_steps}/{plan.steps.length}
      </p>
      : <button type="button" className="studio-approve" disabled={typeof instance !== "string" || busy || approving}
        onClick={() => void approve()}>{approving ? "正在确认…" : "确认并全部执行"}</button>}
    {(error || execution?.error) && <p role="alert">{error || execution?.error}</p>}
  </section>;
}
