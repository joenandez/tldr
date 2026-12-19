// The duplicate-host flag (hosts.conflict_at) is the time of the last refused duplicate hello. The live socket
// that has had the identity to itself for a full ping cycle since then clears it, so a past clone never leaves a
// flag behind. True when it cleared one (the caller tells the live socket).
import { PING_INTERVAL_MS } from "../../messaging/src/protocol/relay_wire.mjs";
import { FLAP_WINDOW_MS } from "./flap.mjs";

export function clearOldConflict(s) {
  const { ctx } = s;
  const h =
    s.hostId && ctx.hub.live.get(s.hostId) === s && ctx.store.getHost(s.hostId);
  if (!h?.conflict_at) return false;
  // A flapping flag is renewed by every supersession: it clears only after a clean window since the last one.
  const clean =
    h.conflict_reason === "flapping" ? FLAP_WINDOW_MS : PING_INTERVAL_MS;
  if (ctx.clock.now() - Date.parse(h.conflict_at) < clean) return false;
  ctx.store.clearConflict(h.host_id);
  ctx.log("relay_conflict_cleared", {
    host_id: h.host_id,
    since: h.conflict_at,
  });
  return true;
}
