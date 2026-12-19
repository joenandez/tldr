/* eslint-disable no-await-in-loop -- failed deliveries are settled one after the other by design */
// Outbound losses (design §15 M1): a delivery that can never be pushed ends as a visible failure on
// the requester's root. The intent row is written to connector.db BEFORE anything that can be lost,
// so a crash at any point is resumed (resumeFailing), never swallowed.
import { globalId } from "../../messaging/src/protocol/relay_wire.mjs";
import { failRoot } from "./relay_connector_commit.mjs";
import { isDaemonDown } from "./relay_connector_daemon.mjs";
import { parseProxy } from "./relay_connector_env.mjs";

const SWEEP_WINDOW_MS = 3 * 60 * 60 * 1000;
const RETRY_BASE_MS = 30_000;
const RETRY_MAX_MS = 15 * 60_000;

// The wait before try n+1 (n from 0), scaled by ctx.retryScale: for a claim given back, and for a root that
// could not be failed yet.
export const retryDelay = (n) => Math.min(RETRY_BASE_MS * 2 ** n, RETRY_MAX_MS);
// An outbound row with this detail is not a delivery but the intent to fail a root because its host rejected a
// reply (delivery_id = the reply's global id). It rides the same `failing` rows and resumeFailing as the rest.
const REPLY_REJECTED = "reply_rejected:";

const replyText = (ctx, thread, code) =>
  `A reply from ${ctx.peers?.get(thread.peer_host) ?? thread.peer_host} could not be applied: ${code}`;

export async function deliveryOf(ctx, proxy, messageId) {
  const listed = await ctx.daemon.request("message.delivery.list", {
    message_id: messageId,
  });
  return (
    listed.endpoint_deliveries.find(
      (d) => d.endpoint_id === proxy.endpoint_id,
    ) ?? null
  );
}

// A root that cannot be closed yet (the daemon refuses, e.g. blocked_unread while later mail of the proxy is
// still unread) must not stop the connector: the row stays `failing` and a later tick retries. Only a daemon that
// is down is rethrown (the session waits for it). The row waits out a backoff before its next try (resumeFailing
// skips it until then), and a refusal is logged once per (row, code), not on every try.
function deferred(ctx, deliveryId, error) {
  if (isDaemonDown(error)) throw error;
  const seen = (ctx.deferredFails ??= new Map());
  const prior = seen.get(deliveryId);
  const n = (prior?.n ?? 0) + 1;
  seen.set(deliveryId, {
    n,
    code: error.code,
    at: Date.now() + ctx.retryScale * retryDelay(n - 1),
  });
  if (prior && prior.code === error.code) return;
  ctx.log({
    event: "relay_root_fail_deferred",
    status: "error",
    params: { delivery_id: deliveryId },
    result: { code: error.code ?? "error", message: error.message },
    stack: error.stack,
  });
}

// Fails the requester's root once the delivery is failed; a holder's failed delivery ends here.
// Any message a requester could not send ends its root visibly; a root already closed is left alone.
async function settleFailing(ctx, deliveryId) {
  const row = ctx.map.outbound(deliveryId);
  const thread = row?.thread ? ctx.map.thread(row.thread) : null;
  if (thread?.role === "requester") {
    const reply = row.detail.startsWith(REPLY_REJECTED);
    const text = reply
      ? replyText(ctx, thread, row.detail.slice(REPLY_REJECTED.length))
      : row.detail.replace(/_/g, " ");
    try {
      await failRoot(ctx, thread, {
        deliveryId,
        text,
        ...(reply ? { body: text } : {}),
      });
    } catch (error) {
      deferred(ctx, deliveryId, error);
      return;
    }
  }
  ctx.deferredFails?.delete(deliveryId);
  ctx.map.putOutbound({
    deliveryId,
    messageId: row.message_id,
    state: "failed",
    detail: row.detail,
  });
}

// The relay refused the push (or the message can never be forwarded): fail the delivery, then its root.
export async function failDelivery(ctx, claim, { env, thread, code }) {
  ctx.map.putOutbound({
    deliveryId: claim.delivery_id,
    messageId: claim.message_id,
    envId: env?.id,
    thread: thread?.thread,
    state: "failing",
    detail: code,
  });
  await ctx.daemon.request("delivery.complete", {
    delivery_id: claim.delivery_id,
    token: claim.token,
    outcome: "failed",
    cause: `relay_${code}`.slice(0, 64),
  });
  ctx.map.delKv(`claim:${claim.delivery_id}`); // the token is spent
  await settleFailing(ctx, claim.delivery_id);
  ctx.log({
    event: "relay_push_failed",
    status: "failed",
    params: { delivery_id: claim.delivery_id, id: env?.id },
    result: { code },
  });
}

// The requester's host rejected a reply (follow-up of a thread it knows): its own root, if still open, ends as
// a visible failure. The intent is written first, then attempted; a refusal leaves the row `failing` for
// resumeFailing. Never throws into the inbound loop (it must not wedge). Only the thread's peer host can do this
// (a stranger's refused frame closes nothing).
export async function failRejectedReply(ctx, env, code) {
  try {
    const thread = ctx.map.thread(env.thread);
    if (thread?.role !== "requester" || env.from.host !== thread.peer_host)
      return;
    ctx.map.putOutbound({
      deliveryId: env.id,
      messageId: env.id,
      thread: env.thread,
      state: "failing",
      detail: `${REPLY_REJECTED}${code}`,
    });
    await settleFailing(ctx, env.id);
  } catch (error) {
    ctx.log({
      event: "relay_reply_root_failed",
      status: "error",
      params: { id: env.id, thread: env.thread },
      result: { code: error.code ?? "error", message: error.message },
      stack: error.stack,
    });
  }
}

// A request that failed before its first push has no thread yet; rebuild it from the daemon's view
// (the root whose attempt this proxy holds) so its root can still be failed.
async function adoptThread(ctx, proxy, conversationId) {
  const view = await ctx.daemon.request("lifecycle.view", {
    conversation_id: conversationId,
  });
  const root = view.chains?.find((c) =>
    c.attempts.some((a) => a.custodian_endpoint_id === proxy.endpoint_id),
  );
  const peer = parseProxy(proxy.provider_session_id);
  if (!root || !peer || !root.opening_message_id) return null;
  const row = {
    thread: globalId(ctx.hostId, conversationId),
    conversation_id: conversationId,
    root_id: root.root_obligation_id,
    proxy_principal_id: proxy.principal_id,
    proxy_endpoint_id: proxy.endpoint_id,
    local_endpoint_id: root.requester?.endpoint_id ?? null,
    peer_host: peer.host,
    peer_address: peer.address,
    open_gid: globalId(ctx.hostId, root.opening_message_id),
    role: "requester",
  };
  ctx.map.putThread(row);
  return row;
}

// Failed deliveries nobody told the requester about: claim attempts exhausted (M1.1). Recorded as
// intents here; resumeFailing closes the roots.
export async function sweepExhausted(ctx, proxy) {
  const listed = await ctx.daemon.request("inbox.list", {
    principal_id: proxy.principal_id,
    endpoint_id: proxy.endpoint_id,
    since: new Date(Date.now() - SWEEP_WINDOW_MS).toISOString(),
    limit: 200,
  });
  for (const message of listed.messages.filter(
    (m) => m.delivery_state === "failed",
  )) {
    if (ctx.map.outboundByMessage(message.message_id)) continue;
    const delivery = await deliveryOf(ctx, proxy, message.message_id);
    if (!delivery) continue;
    const thread =
      ctx.map.threadByConversation(message.conversation_id) ??
      (await adoptThread(ctx, proxy, message.conversation_id));
    ctx.map.putOutbound({
      deliveryId: delivery.delivery_id,
      messageId: message.message_id,
      envId: globalId(ctx.hostId, message.message_id),
      thread: thread?.thread,
      state: "failing",
      detail: "claim_attempts_exhausted",
    });
  }
}

async function resumeRow(ctx, row) {
  const thread = row.thread ? ctx.map.thread(row.thread) : null;
  if (thread && row.detail.startsWith(REPLY_REJECTED)) {
    await settleFailing(ctx, row.delivery_id);
    return;
  }
  const delivery = thread
    ? await deliveryOf(
        ctx,
        { endpoint_id: thread.proxy_endpoint_id },
        row.message_id,
      )
    : null;
  if (!thread)
    ctx.map.putOutbound({
      deliveryId: row.delivery_id,
      messageId: row.message_id,
      state: "failed",
      detail: row.detail,
    });
  else if (delivery?.state === "failed")
    await settleFailing(ctx, row.delivery_id);
}

// Resumes intents a crash interrupted: the delivery is failed but its root may still be open. One row that
// cannot be settled now never keeps the rest of the tick (the pump) from running.
export async function resumeFailing(ctx) {
  for (const row of ctx.map.outboundFailing()) {
    if ((ctx.deferredFails?.get(row.delivery_id)?.at ?? 0) > Date.now())
      continue;
    try {
      await resumeRow(ctx, row);
    } catch (error) {
      deferred(ctx, row.delivery_id, error);
    }
  }
}
