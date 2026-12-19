// hello verification and the duplicate/stale host rule (design §15 M4).
import { createPublicKey, verify } from "node:crypto";
import { PONG_TIMEOUT_MS } from "../../messaging/src/protocol/relay_wire.mjs";

// host: a hosts row (host_id, public_key).
export function verifyHello(host, nonce, sigB64) {
  try {
    const key = createPublicKey({
      key: Buffer.from(host.public_key, "base64"),
      format: "der",
      type: "spki",
    });
    const msg = Buffer.from(`tldr-relay-hello\n${host.host_id}\n${nonce}`);
    return verify(null, msg, key, Buffer.from(sigB64, "base64"));
  } catch {
    return false;
  }
}

// What to do with a verified host that may already have a socket:
// "admit" | "duplicate" | "replace" (the current socket is stale).
export function liveVerdict(current, nowMs) {
  if (!current) return "admit";
  return nowMs - current.lastSeen <= PONG_TIMEOUT_MS ? "duplicate" : "replace";
}
