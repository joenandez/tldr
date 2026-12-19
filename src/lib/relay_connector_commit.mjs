/* eslint-disable no-await-in-loop -- a payload is committed one attempt after the other by design */
// Committing a relayed frame to the daemon exactly once (design §5.4 + §15 B1/M5): the payload is
// stored BEFORE the call and a retry reuses it, so a re-read generation can never collide with the
// idempotency hash. Also the one place a requester root is failed (M1: loss is never silent).
import { isDaemonDown } from "./relay_connector_daemon.mjs";

export const POISON_AFTER = 5;
// M5 permanent refusals: the frame can never commit here. Everything else is transient.
const PERMANENT = new Set([
  "session_not_found",
  "session_ended",
  "session_ambiguous",
  "obligation_conflict",
  "malformed_request",
  "conversation_unknown",
  "idempotency_collision",
  "identity_conflict",
  "peer_mismatch",
  "wrong_host",
]);

export class Refusal extends Error {
  constructor(code, message) {
    super(message ?? code);
    this.code = code;
  }
}

// 'down' (daemon unavailable: stop, never counted), 'permanent' (reject with a receipt), 'transient'.
export function classify(error) {
  if (isDaemonDown(error)) return "down";
  return PERMANENT.has(error?.code) ? "permanent" : "transient";
}

// A payload built once and kept: "null" is built-and-nothing-to-commit, NULL is not built yet.
async function storedPayload(ctx, gid, build) {
  const row = ctx.map.inbound(gid);
  if (row.payload !== null) return row.payload;
  const payload = JSON.stringify(await build({ refresh: false }));
  ctx.map.setInbound(gid, { payload });
  return payload;
}

// After a refusal the commit wrote nothing, so rebuild from fresh reads: a new payload, or null.
// A payload built on a remembered identity (cached) is rebuilt once after ANY error but a daemon that is down.
async function refreshed(ctx, gid, { stored, build, error, attempt, cached }) {
  const conflict = error.code === "obligation_conflict" && attempt < 2;
  if (!conflict && !(cached && attempt < 1 && !isDaemonDown(error)))
    return null;
  const fresh = JSON.stringify(await build({ refresh: true }));
  // The same payload again is worth one retry after a re-registration, not after a conflict that stays.
  if (fresh === stored && error.code === "obligation_conflict") return null;
  ctx.map.setInbound(gid, { payload: fresh });
  ctx.log({
    event: "relay_inbound_payload_refreshed",
    status: "warn",
    params: { id: gid },
    result: { code: error.code },
  });
  return fresh;
}

/**
 * @param build async ({refresh}) -> payload | null (null: nothing to commit)
 * @param onCommitted async (result) run before the row is marked committed, so a crash replays it
 */
export async function commitStored(ctx, gid, hooks) {
  let payload = await storedPayload(ctx, gid, hooks.build);
  for (let attempt = 0; payload !== "null"; attempt += 1) {
    try {
      const result = await ctx.daemon.request(
        "message.commit",
        JSON.parse(payload),
      );
      await hooks.onCommitted?.(result);
      ctx.map.setInbound(gid, {
        state: "committed",
        local_message_id: result.message_id,
      });
      return result;
    } catch (error) {
      payload = await refreshed(ctx, gid, {
        build: hooks.build,
        stored: payload,
        error,
        attempt,
        cached: hooks.cachedIdentity,
      });
      if (payload === null) throw error;
    }
  }
  ctx.map.setInbound(gid, { state: "committed", detail: "nothing_to_commit" });
  return null;
}

export async function proxyGeneration(ctx, endpointId) {
  const listed = await ctx.daemon.request("endpoint.list", {
    endpoint_id: endpointId,
    include_closed: true,
    limit: 1,
  });
  const row = listed.endpoints?.find((e) => e.endpoint_id === endpointId);
  if (!row)
    throw new Refusal(
      "endpoint_unknown",
      `proxy endpoint ${endpointId} is gone`,
    );
  return row.process_generation;
}

export async function chainOf(ctx, rootId) {
  const view = await ctx.daemon.request("lifecycle.view", {
    root_obligation_id: rootId,
  });
  return view.chains?.[0] ?? null;
}

// Closes the requester's root `failure` from its proxy. Idempotent by relay-fail:<key> (a delivery id, or the
// id of a reply that was rejected); a root that is already closed is left alone. The proxy must hold no unread
// mail in the thread (blocked_unread), so callers fail/ack the delivery first, and retry when it still refuses.
export async function failRoot(ctx, thread, { deliveryId, text, body }) {
  const chain = thread.root_id ? await chainOf(ctx, thread.root_id) : null;
  if (!chain || chain.status === "done") return "already_closed";
  const generation = await proxyGeneration(ctx, thread.proxy_endpoint_id);
  const payload = {
    sender_principal_id: thread.proxy_principal_id,
    conversation_id: thread.conversation_id,
    body: body ?? `Not delivered: ${text}`,
    idempotency_key: `relay-fail:${deliveryId}`,
    obligation_effect: {
      type: "close.fulfilled",
      outcome: "failure",
      obligation_id: chain.root_obligation_id,
      generation: chain.generation,
      sender_endpoint_id: thread.proxy_endpoint_id,
      process_generation: generation,
    },
  };
  try {
    await ctx.daemon.request("message.commit", payload);
  } catch (error) {
    if (!["obligation_conflict", "idempotency_collision"].includes(error.code))
      throw error;
    // Closed meanwhile (or a changed generation after an earlier commit): done iff the root is closed.
    if ((await chainOf(ctx, thread.root_id))?.status !== "done") throw error;
  }
  ctx.log({
    event: "relay_root_failed",
    status: "ok",
    params: { root: thread.root_id, delivery_id: deliveryId },
    result: { text },
  });
  return "closed";
}
