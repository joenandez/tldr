/* eslint-disable no-await-in-loop -- a proxy is drained oldest first, one delivery after the other, by design */
// Outbound: claim -> push -> complete + acknowledge (design §5.2 + §15 B1/M1). Per proxy endpoint the
// oldest unfinished delivery is always the one worked on (never a newer one past it), claimed by
// delivery_id, and only while the relay link is up.
import { buildEnvelope, Unforwardable } from "./relay_connector_env.mjs";
import { claimHead } from "./relay_connector_claim.mjs";
import {
  deliveryOf,
  failDelivery,
  retryDelay,
} from "./relay_connector_failures.mjs";

export { resumeFailing, sweepExhausted } from "./relay_connector_failures.mjs";

// Proxy endpoints this app holds: runtime reference, provider_session_id relay:<address>@<host_id>.
export async function discoverProxies(ctx) {
  const listed = await ctx.daemon.request("endpoint.list", {
    runtime: "reference",
    authority_name: "relay",
    provider_session_id_prefix: "relay:",
    limit: 500,
  });
  return listed.endpoints.filter((e) => e.state !== "closed");
}

// The oldest unread delivery of the proxy, in receive order (inbox.list: delivery time, then id).
async function headOf(ctx, proxy) {
  const listed = await ctx.daemon.request("inbox.list", {
    principal_id: proxy.principal_id,
    endpoint_id: proxy.endpoint_id,
    unread_only: true,
    limit: 1,
  });
  const message = listed.messages[0];
  const delivery = message
    ? await deliveryOf(ctx, proxy, message.message_id)
    : null;
  return delivery ? { ...delivery, message_id: message.message_id } : null;
}

// Unsent: nothing left this process, the attempt is given back. Otherwise a plain release (counts
// toward the 8-claim cap) with a local backoff; a re-push is deduplicated by the relay. `backoff` can ask
// for the backoff of an unsent release too (a push the relay refused is not stored there either).
async function release(ctx, claim, { unsent, cause, backoff = !unsent }) {
  const reason = cause ? { cause } : {};
  await ctx.daemon.request("delivery.release", {
    delivery_id: claim.delivery_id,
    token: claim.token,
    ...(unsent ? { outcome: "aborted_unsent" } : reason),
  });
  ctx.map.delKv(`claim:${claim.delivery_id}`); // the token is spent
  if (!backoff) return;
  const n = (ctx.retries.get(claim.delivery_id)?.n ?? 0) + 1;
  ctx.retries.set(claim.delivery_id, {
    n,
    at: Date.now() + ctx.retryScale * retryDelay(n - 1),
  });
}

async function finishDelivered(
  ctx,
  proxy,
  { delivery_id: deliveryId, message_id: messageId },
) {
  await ctx.daemon.request("message.acknowledge", {
    message_id: messageId,
    endpoint_id: proxy.endpoint_id,
    process_generation: proxy.process_generation,
  });
  ctx.map.putOutbound({ deliveryId, messageId, state: "done" });
  ctx.retries.delete(deliveryId);
}

async function complete(ctx, claim) {
  await ctx.daemon.request("delivery.complete", {
    delivery_id: claim.delivery_id,
    token: claim.token,
    outcome: "delivered",
  });
  ctx.map.delKv(`claim:${claim.delivery_id}`); // the token is spent
}

// The envelope for a claim, or the reason it will not be pushed: { env, thread } | { skip } | { unforwardable }.
async function prepare(ctx, proxy, claim) {
  try {
    return await buildEnvelope(ctx, proxy, claim);
  } catch (error) {
    if (error instanceof Unforwardable) return { unforwardable: error.code };
    throw error;
  }
}

async function send(ctx, claim, { env, thread }) {
  ctx.map.putOutbound({
    deliveryId: claim.delivery_id,
    messageId: claim.message_id,
    envId: env.id,
    thread: thread.thread,
    state: "pushed",
  });
  const started = Date.now();
  try {
    const answer = await ctx.link.push(env);
    ctx.log({
      event: "relay_push",
      status: answer.ok ? "ok" : "rejected",
      params: {
        delivery_id: claim.delivery_id,
        id: env.id,
        effect: env.effect.type,
      },
      result: answer.ok
        ? {
            seq: answer.seq,
            peer_online: answer.peer.online,
            held: answer.peer.held,
          }
        : { code: answer.code },
      latency_ms: Date.now() - started,
    });
    return answer;
  } catch (error) {
    ctx.log({
      event: "relay_push_dropped",
      status: "retry",
      params: { delivery_id: claim.delivery_id, id: env.id },
      result: { code: error.code, sent: error.sent },
    });
    await release(ctx, claim, { unsent: error.sent === false });
    return null;
  }
}

// A holder's reply that the relay's full mailbox refused is backpressure, not a loss: the claim is given back
// (not counted toward the claim cap) and the head waits out a backoff. Later mail of this proxy waits behind it.
async function backpressure(ctx, claim, { env }) {
  ctx.log({
    event: "relay_push_backpressure",
    status: "retry",
    params: { delivery_id: claim.delivery_id, id: env.id },
    result: { code: "mailbox_full" },
  });
  await release(ctx, claim, { unsent: true, backoff: true });
}

async function pushClaimed(ctx, proxy, claim) {
  const built = await prepare(ctx, proxy, claim);
  const logged = (event, status, result) =>
    ctx.log({
      event,
      status,
      params: { delivery_id: claim.delivery_id },
      result,
    });
  if (built.unforwardable) {
    logged("relay_push_unforwardable", "failed", { code: built.unforwardable });
    await release(ctx, claim, { cause: built.unforwardable });
    return;
  }
  const answer = built.skip ? { ok: true } : await send(ctx, claim, built);
  if (built.skip) logged("relay_push_skipped", "ok", { reason: built.skip });
  if (answer?.ok) {
    await complete(ctx, claim);
    await finishDelivered(ctx, proxy, claim);
  } else if (answer?.code === "mailbox_full" && built.thread.role === "holder")
    await backpressure(ctx, claim, built);
  else if (answer)
    await failDelivery(ctx, claim, { ...built, code: answer.code });
}

// A head that waits out a backoff is not worked on (nor kept `dirty`) until its time; outboundTick wakes it then.
function waiting(ctx, proxy, retryAt) {
  if (!retryAt) return "blocked";
  (ctx.waiting ??= new Map()).set(proxy.endpoint_id, retryAt);
  return "backoff";
}

// One step on a proxy's head: "next" (progress), "blocked" (the head cannot be worked yet), "backoff" (it waits
// out a retry delay), "drained".
async function step(ctx, proxy) {
  const head = await headOf(ctx, proxy);
  const retryAt = ctx.retries.get(head?.delivery_id)?.at ?? 0;
  const backedOff = retryAt > Date.now();
  const claim =
    head && head.state !== "delivered" && !backedOff
      ? await claimHead(ctx, proxy, head)
      : null;
  if (claim) await pushClaimed(ctx, proxy, claim);
  else if (head?.state === "delivered") await finishDelivered(ctx, proxy, head);
  if (!head) return "drained";
  const worked = claim || head.state === "delivered";
  return worked ? "next" : waiting(ctx, proxy, backedOff && retryAt);
}

// Drains one proxy, oldest first. Stops when the link is down or the head is blocked.
export async function pumpProxy(ctx, proxy) {
  for (;;) {
    if (!ctx.link.connected) return "offline";
    const result = await step(ctx, proxy);
    if (result !== "next") return result;
  }
}
