import { AgentAvatar as Avatar } from "@auroraview/agent-ui";
import { AudioWaveform } from "lucide-react";
import type { Agent } from "./api";

export function AgentMark() {
  return <span className="mesh-mark" aria-hidden="true"><AudioWaveform size={20} strokeWidth={2.4} /></span>;
}

export function AgentAvatar({ agent }: { agent?: Agent }) {
  return <span className="agent-avatar" aria-hidden="true"><Avatar avatar={agent?.avatar} /></span>;
}
