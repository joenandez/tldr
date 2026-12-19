// Post-auth frame handlers: push, pull, ack. `s.ctx` is the relay context.
import { HOME_HANDLERS } from "./frames_homes.mjs";
import {
  idPrefixMatches,
  wakeNeeded,
} from "../../messaging/src/protocol/relay_wire.mjs";

// why: { code, field } as produced by validateFrame or refusal().
export function reject(s, id, why) {
  const shown = String(id ?? "").slice(0, 200);
  s.send({ t: "rejected", id: shown, code: why.code });
  s.ctx.log("relay_push_rejected", {
    host_id: s.hostId,
    id: shown,
    code: why.code,
    field: why.field,
  });
}

// A waker failure must never be an unhandled rejection: log it, the next rescan retries.
export const wakerFailed = (ctx, hostId) => (error) =>
  ctx.log("relay_waker_error", {
    host_id: hostId,
    error: error?.message,
    stack: error?.stack,
  });

// A failed or slow off-box sync closes the socket; the sender re-pushes (same global id, same seq). Never a rejection.
const durableFailed = (s, id, t0) => (e) => {
  s.ctx.log("relay_durable_failed", {
    host_id: s.hostId,
    id,
    status: "closed",
    code: e?.code,
    error: e?.message,
    latency_ms: s.ctx.clock.now() - t0,
  });
  s.ws.close(1011);
};

function deliver(ctx, target, { wake, inserted }) {
  if (!inserted) return;
  if (ctx.hub.online(target)) ctx.hub.nudge(target);
  else if (wake)
    Promise.resolve()
      .then(() => ctx.waker.onWakeMail(target))
      .catch(wakerFailed(ctx, target));
}

function refusal(s, env, target) {
  if (!idPrefixMatches(env, s.hostId))
    return { code: "forged_sender", field: "env.id" };
  if (!target || target.revoked_at)
    return { code: "unknown_host", field: "env.to.host" };
  return null;
}

// An unacked backlog beyond ctx.maxPending is refused to the sender, never silently dropped. A retry of a
// stored message and receipts (tiny, one per message) always pass.
function full(ctx, env, target) {
  return (
    env.receipt === undefined &&
    ctx.store.pending(target.host_id).count >= ctx.maxPending &&
    !ctx.store.hasMail(target.host_id, env.id)
  );
}

function accept(s, env, target) {
  const { ctx } = s;
  if (full(ctx, env, target)) {
    ctx.log("relay_mailbox_full_refused", {
      host_id: s.hostId,
      to: target.host_id,
      id: env.id,
    });
    reject(s, env.id, { code: "mailbox_full", field: "env.to.host" });
    return;
  }
  const t0 = ctx.clock.now();
  const wake = wakeNeeded(env); // never trust a client flag
  const { seq, inserted } = ctx.store.push({
    toHost: target.host_id,
    fromHost: s.hostId,
    globalId: env.id,
    wake,
    env,
  });
  const held = target.wake_state === "refused" ? target.wake_reason : null;
  if (held && inserted && env.receipt === undefined)
    ctx.held.mint({
      toHost: target.host_id,
      fromHost: s.hostId,
      gid: env.id,
      reason: held,
    });
  const online = ctx.hub.online(target.host_id);
  const accepted = { t: "accepted", id: env.id, seq, peer: { online, held } };
  if (ctx.durable)
    s.sendAfter(ctx.durable(), accepted, durableFailed(s, env.id, t0));
  else s.send(accepted);
  ctx.log("relay_push", {
    host_id: s.hostId,
    to: target.host_id,
    id: env.id,
    seq,
    wake,
    dup: !inserted,
    status: "accepted",
    latency_ms: ctx.clock.now() - t0,
  });
  deliver(ctx, target.host_id, { wake, inserted });
}

export function onPush(s, f) {
  const target = s.ctx.store.getHost(f.env.to.host);
  const bad = refusal(s, f.env, target);
  if (bad) reject(s, f.env.id, bad);
  else accept(s, f.env, target);
}

// One body that will not decrypt must not block the host's other mail: set it aside (ciphertext kept),
// log it once, and tell the sender with the wire's existing rejected receipt.
function quarantine(s, row) {
  const { ctx, hostId } = s;
  if (ctx.store.quarantine(hostId, row.seq) !== 1) return;
  ctx.log("relay_body_undecryptable", {
    level: "error",
    host_id: hostId,
    seq: row.seq,
    id: row.global_id,
    from: row.from_host,
    error: row.error.message,
  });
  if (row.global_id.includes("/msg_"))
    ctx.held.mint({
      toHost: hostId,
      fromHost: row.from_host,
      gid: row.global_id,
      reason: "body_undecryptable",
      status: "rejected",
    });
}

export function onPull(s, f) {
  const { ctx } = s;
  let rows;
  try {
    const { mails, bad } = ctx.store.pullSettled(
      s.hostId,
      f.after_seq,
      f.limit,
    );
    for (const row of bad) quarantine(s, row);
    rows = mails;
  } catch (e) {
    // Any other read failure must not crash the relay; the host's mail waits.
    ctx.log("relay_pull_failed", {
      host_id: s.hostId,
      after_seq: f.after_seq,
      error: e.message,
      stack: e.stack,
    });
    rows = [];
  }
  for (const m of rows) s.send({ t: "mail", seq: m.seq, env: m.env });
  s.send({ t: "drained", head_seq: ctx.store.head(s.hostId) });
  // The connector polls every few seconds: an empty answer is not worth a log line.
  if (rows.length > 0)
    ctx.log("relay_pull", {
      host_id: s.hostId,
      after_seq: f.after_seq,
      count: rows.length,
    });
}

export function onAck(s, f) {
  const { ctx } = s;
  const through = ctx.store.ack(s.hostId, f.through_seq);
  s.send({ t: "acked", through_seq: through });
  ctx.waker.onAck(s.hostId);
  ctx.log("relay_ack", { host_id: s.hostId, through_seq: through });
}

export const HANDLERS = {
  push: onPush,
  pull: onPull,
  ack: onAck,
  ...HOME_HANDLERS,
};
