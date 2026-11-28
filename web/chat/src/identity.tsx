import { AudioWaveform, Bot } from "lucide-react";
import type { Agent } from "./api";

export function AgentMark() {
  return <span className="mesh-mark" aria-hidden="true"><AudioWaveform size={20} strokeWidth={2.4} /></span>;
}

export function AgentAvatar({ agent }: { agent?: Agent }) {
  const avatar = agent?.avatar?.trim();

  return (
    <span className="agent-avatar" aria-hidden="true">
      {avatar?.match(/^https?:\/\//i)
        ? <img alt="" src={avatar} referrerPolicy="no-referrer" />
        : avatar ? <span>{avatar}</span> : <Bot size={18} />}
    </span>
  );
}
