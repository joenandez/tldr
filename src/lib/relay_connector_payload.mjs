// Inbound: a relay envelope -> the exact `message.commit` payload (design §5.4, §15 B1/B2/M3/M5).
// Every builder re-reads what can go stale (generation, custody, proxy process generation), so a
// refresh after `obligation_conflict` rebuilds from fresh facts. Never forwards `metadata.notice`.
import { parseGlobalId } from "../../messaging/src/protocol/relay_wire.mjs";
import {
  chainOf,
  proxyGeneration,
  Refusal,
} from "./relay_connector_commit.mjs";

const DEFAULT_REASON = "Opened by a remote host over the relay";

// Remote metadata passes through, minus the daemon-owned notice key; our own `relay` marker wins.
function metadataFor(env) {
  const { notice: _notice, relay: _relay, ...rest } = env.metadata ?? {};
  return {
    ...rest,
    relay: {
      global_id: env.id,
      from: { host: env.from.host, address: env.from.address },
    },
  };
}

// A local message id for a wire id: our own ids strip to the local id; others need a committed row.
export function localMessageId(ctx, gid) {
  const parsed = parseGlobalId(gid);
  if (!parsed) return null;
  return parsed.host === ctx.hostId
    ? parsed.local
    : (ctx.map.inbound(gid)?.local_message_id ?? null);
}

export function openPayload(ctx, env, { target, proxy }) {
  return {
    destination_principal_id: target.principal_id,
    conversation_metadata: {
      subject:
        env.subject?.trim() ||
        `Request from ${env.from.display ?? env.from.address}`,
      reason: env.reason?.trim() || DEFAULT_REASON,
    },
    sender_principal_id: proxy.principal_id,
    body: env.body,
    idempotency_key: `relay:${env.id}`,
    metadata: metadataFor(env),
    obligation_effect: {
      type: "open",
      target_principal_id: target.principal_id,
      target_endpoint_id: target.endpoint_id,
      completion_mode: "message_committed",
      sender_endpoint_id: proxy.endpoint_id,
      process_generation: proxy.process_generation,
    },
  };
}

// M3: a non-open frame must come from the thread's peer. An `agent:` target is pinned to the
// session that first answers (the address the opener could not know).
export function checkPeer(ctx, thread, env) {
  if (env.from.host !== thread.peer_host)
    throw new Refusal(
      "peer_mismatch",
      "frame is not from the thread's peer host",
    );
  if (env.from.address === thread.peer_address) return;
  if (thread.peer_address.startsWith("agent:") && thread.role === "requester") {
    ctx.map.pinPeerAddress(thread.thread, env.from.address);
    return;
  }
  throw new Refusal(
    "peer_mismatch",
    "frame is not from the thread's peer address",
  );
}

// The requester's own effect for a frame from the holder: a root close, or progress on the attempt
// P holds. A closed root, or no open attempt, degrades to `none` with the body kept (B1).
function requesterEffect(env, chain, actor) {
  const attempt = chain?.attempts?.find(
    (a) =>
      a.status === "open" &&
      a.custodian_endpoint_id === actor.sender_endpoint_id,
  );
  if (!chain || chain.status === "done" || !attempt)
    return { type: "none", ...actor };
  const closes = {
    "close.fulfilled": () => ({ outcome: env.effect.outcome }),
    "close.cancelled": () => ({
      reason: env.effect.reason,
      source: env.effect.source ?? "remote",
    }),
  };
  if (env.root && closes[env.effect.type]) {
    return {
      type: env.effect.type,
      obligation_id: chain.root_obligation_id,
      generation: chain.generation,
      ...closes[env.effect.type](),
      ...actor,
    };
  }
  return {
    type: "update",
    obligation_id: attempt.obligation_id,
    generation: attempt.generation,
    ...actor,
  };
}

export async function followUpPayload(ctx, env, thread) {
  const generation = await proxyGeneration(ctx, thread.proxy_endpoint_id);
  const chain =
    thread.role === "requester" && thread.root_id
      ? await chainOf(ctx, thread.root_id)
      : null;
  // The holder's mirror root belongs to its own session: whatever the requester sends is a plain message.
  const actor = {
    sender_endpoint_id: thread.proxy_endpoint_id,
    process_generation: generation,
  };
  const effect =
    thread.role === "requester"
      ? requesterEffect(env, chain, actor)
      : { type: "none", ...actor };
  const replyTo = env.in_reply_to ? localMessageId(ctx, env.in_reply_to) : null;
  return {
    sender_principal_id: thread.proxy_principal_id,
    conversation_id: thread.conversation_id,
    body: env.body,
    idempotency_key: `relay:${env.id}`,
    metadata: metadataFor(env),
    ...(replyTo ? { in_reply_to_message_id: replyTo } : {}),
    ...(effect.type === "none" && thread.local_endpoint_id
      ? { recipient_endpoint_id: thread.local_endpoint_id }
      : {}),
    obligation_effect: effect,
  };
}
