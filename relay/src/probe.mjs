// Telling a reconnect from a clone. One host identity is held by one live socket, and what a socket sent
// before this hello proves nothing about it now: after a suspend the relay reads the old socket's queued pongs
// and frames before its close. So a hello that meets a live-looking socket pings it with a fresh random nonce;
// only a pong that echoes exactly that nonce, within the relay's own deadline, proves it is alive.
import { randomBytes } from "node:crypto";
import { PONG_TIMEOUT_MS } from "../../messaging/src/protocol/relay_wire.mjs";

// How long a probe waits for the echo. A half-open old socket (no FIN, no echo) exists only while its own
// liveness deadline (PONG_TIMEOUT_MS from its last sign of life) has not fired: a host that was stopped longer
// already had its old socket closed. A real clone echoes in one round trip. So the wait is the time left on
// that deadline, and never more than PROBE_BOUND_MS. A false "dead" verdict on a real clone is cheap: it
// reconnects, probes the socket that replaced it, and that one's echo gets it refused and flagged.
export const PROBE_BOUND_MS = 3_000;

/**
 * Probes `cur` for the newcomer `s`; `done(outcome)` runs once: "echo" (cur is alive: a clone), "gone" (cur closed),
 * or "silent" (no echo within the deadline above). It does not run when `s` closes first.
 */
export function probe(s, cur, done) {
  const { ctx } = s;
  const entry = { nonce: randomBytes(8) };
  const probes = (cur.probes ??= new Set());
  let timer = null;
  const finish = (outcome) => {
    if (!probes.delete(entry)) return; // already settled
    ctx.clock.clearTimeout(timer);
    s.cancelProbe = null;
    if (!s.dead) done(outcome);
  };
  entry.finish = finish;
  probes.add(entry);
  s.cancelProbe = () => finish("cancelled");
  const left = PONG_TIMEOUT_MS - (ctx.clock.now() - cur.lastSeen);
  timer = ctx.clock.setTimeout(
    () => finish("silent"),
    Math.max(0, Math.min(PROBE_BOUND_MS, left)),
  );
  cur.ws.ping(entry.nonce);
}

// A pong on `s`: settles every probe whose nonce it echoes. A plain keepalive pong carries no nonce.
export function onPong(s, data) {
  for (const entry of [...(s.probes ?? [])])
    if (Buffer.isBuffer(data) && data.equals(entry.nonce)) entry.finish("echo");
}

// `s` has closed: whoever was probing it learns it is gone.
export function probeGone(s) {
  for (const entry of [...(s.probes ?? [])]) entry.finish("gone");
}
