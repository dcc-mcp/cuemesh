import { AgentAvatar as Avatar } from "@auroraview/agent-ui";
import type { Agent } from "./api";

export function AgentMark() {
  return <img className="mesh-mark" src={`${import.meta.env.BASE_URL}favicon.svg`} alt="" />;
}

export function AgentAvatar({ agent }: { agent?: Agent }) {
  return <span className="agent-avatar" aria-hidden="true"><Avatar avatar={agent?.avatar} /></span>;
}
