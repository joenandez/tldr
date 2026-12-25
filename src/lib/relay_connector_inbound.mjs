/* eslint-disable no-await-in-loop -- a page is applied in order, one mail after the other, by design */
// Inbound: pull after the read cursor, commit each mail exactly once, ack (design §5.4 + §15). Per mail:
// inbound map first (replay -> skip), payload stored before the commit, key relay:<global_id>.
// A permanent refusal pushes a `rejected` receipt FIRST, then marks the row, then acks; a transient
// error stops the batch (head-of-line keeps FIFO) and the 5th consecutive one is poison. The one
// exception is our own outbound mail still to be acked (blocked_unread): after blockedHoldMs it is
// parked, so only its conversation waits and the rest of the mailbox moves on (never dropped: the ack
// stays below it until it commits).
import {
  parseGlobalId,
  receiptId,
} from "../../messaging/src/protocol/relay_wire.mjs";
import {
  classify,
  commitStored,
  POISON_AFTER,
  Refusal,
} from "./relay_connector_commit.mjs";
import {
  followUpPayload,
  checkPeer,
  openPayload,
} from "./relay_connector_payload.mjs";
import {
  drainExpress,
  dutyOf,
  pace,
  startExpress,
} from "./relay_connector_pace.mjs";
import {
  ackProgress,
  applyOrPark,
  heldTooLong,
  retryParked,
} from "./relay_connector_park.mjs";
import { ensureProxy, resolveTarget } from "./relay_connector_proxy.mjs";
import { failRejectedReply } from "./relay_connector_failures.mjs";
import { handleReceipt } from "./relay_connector_receipts.mjs";

const PULL_LIMIT = 50;
export const REJECTED_THREAD = "rejected_thread:"; // kv prefix: a thread whose open was refused for good

async function applyOpen(ctx, env) {
  const build = async ({ refresh } = {}) => {
    const target = await resolveTarget(ctx, env.to.address);
    const proxy = await ensureProxy(ctx, env.from, { fresh: refresh });
    // A sender new to this process: its replies are noticed inside a paced page, not after it (H1).
    if (!ctx.subscribed.has(proxy.principal_id)) ctx.discover = true;
    return openPayload(ctx, env, { target, proxy });
  };
  await commitStored(ctx, env.id, {
    build,
    cachedIdentity: true, // any commit error re-registers the proxy and tries once more
    // From the stored payload, so a replay after a crash maps the thread the same way.
    onCommitted: (result) => {
      const stored = JSON.parse(ctx.map.inbound(env.id).payload);
      const effect = stored.obligation_effect;
      ctx.map.putThread({
        thread: env.thread,
        conversation_id: result.conversation_id,
        root_id: result.root_id,
        proxy_principal_id: stored.sender_principal_id,
        proxy_endpoint_id: effect.sender_endpoint_id,
        local_endpoint_id: effect.target_endpoint_id,
        local_address: env.to.address,
        peer_host: env.from.host,
        peer_address: env.from.address,
        open_gid: env.id,
        role: "holder",
      });
    },
  });
}

async function applyFollowUp(ctx, env) {
  const thread = ctx.map.thread(env.thread);
  if (!thread && ctx.map.kv(`${REJECTED_THREAD}${env.thread}`))
    throw new Refusal("conversation_unknown", "its open was rejected");
  if (!thread) throw new Error(`unknown thread ${env.thread}`); // transient: its open may still be parked behind us
  checkPeer(ctx, thread, env);
  await commitStored(ctx, env.id, {
    build: () => followUpPayload(ctx, env, thread),
  });
  ctx.map.touchThread(env.thread);
}

const isOpen = (env) => env.effect?.type === "open";

async function applyEnvelope(ctx, env) {
  if (env.to.host !== ctx.hostId)
    throw new Refusal("wrong_host", "envelope is for another host");
  if (parseGlobalId(env.id).host !== env.from.host)
    throw new Refusal("malformed_request", "id prefix is not the sender");
  return isOpen(env) ? applyOpen(ctx, env) : applyFollowUp(ctx, env);
}

// Pushes the `rejected` receipt for `env` (deterministic id, so a retry is the same receipt).
async function pushRejection(ctx, env, code) {
  const receipt = {
    v: 1,
    id: receiptId(ctx.hostId, env.id),
    from: { host: ctx.hostId },
    to: { host: parseGlobalId(env.id).host },
    receipt: { of: env.id, status: "rejected", code },
  };
  const answer = await ctx.link.push(receipt);
  ctx.log({
    event: "relay_receipt_pushed",
    status: answer.ok ? "ok" : "refused",
    params: { of: env.id, code },
    result: { relay: answer.ok ? "accepted" : answer.code },
  });
}

async function reject(ctx, env, code) {
  if (!env.receipt) await pushRejection(ctx, env, code);
  // The intent to fail the requester's root is durable before the row is marked: a kill between them replays.
  if (!env.receipt && !isOpen(env)) await failRejectedReply(ctx, env, code);
  ctx.map.setInbound(env.id, { state: "rejected", detail: code });
  ctx.blockedSince.delete(env.id);
  if (isOpen(env))
    ctx.map.setKv(`${REJECTED_THREAD}${env.thread}`, new Date().toISOString());
  ctx.log({
    event: "relay_inbound_rejected",
    status: "rejected",
    params: { id: env.id },
    result: { code },
  });
}

// One mail. Returns "done" (ack it), "stop" (leave it and everything after it unacked) or "park"
// (leave it and the rest of its conversation; the mailbox moves on).
async function applyMail(ctx, { seq, env }, { express = false } = {}) {
  if (
    ctx.map.inbound(env.id)?.state &&
    ctx.map.inbound(env.id).state !== "committing"
  )
    return "done";
  ctx.map.putInbound({ gid: env.id, seq });
  const started = Date.now();
  try {
    if (env.receipt) await handleReceipt(ctx, env);
    else await applyEnvelope(ctx, env);
    ctx.blockedSince.delete(env.id);
    ctx.log({
      event: "relay_inbound_committed",
      status: "ok",
      params: { id: env.id, seq },
      latency_ms: Date.now() - started,
    });
    return "done";
  } catch (error) {
    return failMail(ctx, { seq, env }, { error, express });
  }
}

function logFailure(ctx, { seq, env }, { error, kind }) {
  ctx.log({
    event: "relay_inbound_failed",
    status: kind === "permanent" ? kind : "retry",
    params: { id: env.id, seq },
    result: { code: error.code ?? "error", message: error.message },
    stack: error.stack,
  });
}

// The daemon being down, or our own outbound mail still to be acked, is not the frame's fault: not counted.
const counts = (kind, error) =>
  kind !== "down" && error.code !== "blocked_unread";

async function failMail(ctx, { seq, env }, { error, express }) {
  const kind = classify(error);
  logFailure(ctx, { seq, env }, { error, kind });
  if (kind === "permanent" && !env.receipt) {
    await reject(ctx, env, error.code);
    return "done";
  }
  // An express try is an extra one: only the page's tries count toward the poison limit.
  const counted = counts(kind, error) && !express;
  const fails = ctx.map.inbound(env.id).fails + (counted ? 1 : 0);
  ctx.map.setInbound(env.id, { fails });
  const poisoned = fails >= POISON_AFTER;
  if (poisoned) await reject(ctx, env, "poison");
  if (poisoned) return "done";
  return heldTooLong(ctx, { seq, env }, error) ? "park" : "stop";
}

// One mail of a page: express candidates first, then the mail, then its pause (only inside a backlog).
async function turn(ctx, mail) {
  const express = await drainExpress(ctx, applyMail);
  const started = Date.now();
  const result = await applyOrPark(ctx, mail, applyMail);
  if (result === "stop") return { result, pacedMs: express };
  ctx.afterSeq = mail.seq;
  return { result, pacedMs: express + (await pace(ctx, Date.now() - started)) };
}

async function applyPage(ctx, mails) {
  let pacedMs = 0;
  for (const mail of mails) {
    const turned = await turn(ctx, mail);
    pacedMs += turned.pacedMs;
    if (turned.result === "stop") return { held: true, pacedMs };
    if (ctx.signal?.aborted) break;
  }
  return { held: false, pacedMs };
}

// Pulls one page after the read cursor and applies it in order. A full page is a backlog: it is paced, and
// replies and mail that needs a turn are served between its mails. Returns whether the page was full.
export async function pullAndApply(ctx) {
  await retryParked(ctx, applyMail);
  // pullLimit: an internal runConnector option (tests use small pages); not read from env or config files.
  const limit = ctx.config?.pullLimit ?? PULL_LIMIT;
  const { mails, head_seq: head } = await ctx.link.pull(ctx.afterSeq, limit);
  ctx.headSeq = Math.max(ctx.headSeq, head);
  const full = mails.length === limit;
  ctx.pacing = full && dutyOf(ctx) !== null;
  if (ctx.pacing) startExpress(ctx, mails);
  else ctx.express = null;
  const { held, pacedMs } = await applyPage(ctx, mails);
  await ackProgress(ctx, pacedMs);
  return { full: full && !held };
}
