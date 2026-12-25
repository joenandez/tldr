import { ACADEMY_NAME_RE } from "../../messaging/src/integrations/academy_directory.mjs";
import { homeVerdict } from "../../messaging/src/protocol/relay_gates.mjs";
import { resolveStateRoot } from "../../messaging/src/protocol/state_root_location.mjs";
import { hintAndMark } from "./slack_inbound_hint.mjs";

// This agent is homed on another host, so no copy here is launched or
// answered. One reply says so; hintAndMark keeps the hint's retry rules. Null: not elsewhere.
// Only a slug-safe Academy name is looked up: for it the channel key equals the homes.json id.
export function elsewhereReply({ ctx, entry, agent, eventId }) {
  const name = agent.agentName;
  if (!ACADEMY_NAME_RE.test(name)) return null;
  const stateRoot = resolveStateRoot({ env: ctx.env });
  if (homeVerdict(name, { stateRoot }) !== "elsewhere") return null;
  ctx.logger?.({
    event: "slack_inbound_agent_elsewhere",
    status: "ok",
    params: { agent: name, channel: entry.channel, ts: entry.ts },
  });
  return hintAndMark(
    { ctx, entry, eventId },
    `${name} isn't reachable from Slack right now. You can message it in Subspace.`,
  );
}
