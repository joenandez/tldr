// Requester side of receipts (docs/cross-host.md section 3; design §15 M1.2): the holder's host
// could not or would not take a message. `rejected` closes the requester's root `failure`; `held`
// shows once per (root, reason) as a wake-class update. A receipt never wakes a host by itself.
// A holder's reply that its requester's host rejected is the requester host's to report (it fails its own
// root when it rejects the reply): here it is logged at error level and marked done.
import {
  chainOf,
  commitStored,
  failRoot,
  proxyGeneration,
} from "./relay_connector_commit.mjs";

const failText = (code) => code.replace(/_/g, " ");

async function heldPayload(ctx, { env, outbound, thread }) {
  const chain = await chainOf(ctx, thread.root_id);
  const generation = await proxyGeneration(ctx, thread.proxy_endpoint_id);
  const attempt = chain?.attempts?.find(
    (a) =>
      a.status === "open" &&
      a.custodian_endpoint_id === thread.proxy_endpoint_id,
  );
  if (!attempt || chain.status === "done") return null;
  return {
    sender_principal_id: thread.proxy_principal_id,
    conversation_id: thread.conversation_id,
    body: `Held at the remote host (${env.receipt.code}); it will be delivered when the host can take it.`,
    idempotency_key: `relay:${env.id}`,
    in_reply_to_message_id: outbound.message_id,
    metadata: {
      relay: { receipt: env.id, status: "held", code: env.receipt.code },
    },
    obligation_effect: {
      type: "update",
      obligation_id: attempt.obligation_id,
      generation: attempt.generation,
      sender_endpoint_id: thread.proxy_endpoint_id,
      process_generation: generation,
    },
  };
}

const done = (ctx, env, detail) =>
  ctx.map.setInbound(env.id, { state: "committed", detail });

async function onRejected(ctx, { env, outbound, thread }) {
  const { code } = env.receipt;
  await failRoot(ctx, thread, {
    deliveryId: outbound.delivery_id,
    text: failText(code),
  });
  done(ctx, env, `rejected:${code}`);
}

async function onHeld(ctx, { env, outbound, thread }) {
  const { code } = env.receipt;
  if (ctx.map.hasHeld(thread.root_id, code))
    return done(ctx, env, "held_coalesced");
  await commitStored(ctx, env.id, {
    build: () => heldPayload(ctx, { env, outbound, thread }),
    onCommitted: () => ctx.map.markHeld(thread.root_id, code),
  });
  // A held update that had nothing to say (the root is closed) is not retried.
  return ctx.map.markHeld(thread.root_id, code);
}

const HANDLERS = { rejected: onRejected, held: onHeld };

// Throws what the daemon throws (the caller classifies it).
export async function handleReceipt(ctx, env) {
  const outbound = ctx.map.outboundByEnv(env.receipt.of);
  const thread = outbound?.thread ? ctx.map.thread(outbound.thread) : null;
  if (thread && env.from.host !== thread.peer_host) {
    ctx.log({
      event: "relay_receipt_peer_mismatch",
      status: "warn",
      params: { id: env.id, from: env.from.host, peer: thread.peer_host },
    });
    done(ctx, env, "receipt_peer_mismatch");
  } else if (thread?.role === "requester")
    await HANDLERS[env.receipt.status](ctx, { env, outbound, thread });
  else if (thread && env.receipt.status === "rejected") {
    ctx.log({
      event: "relay_holder_reply_rejected",
      status: "error",
      params: { id: env.id, of: env.receipt.of, thread: thread.thread },
      result: { code: env.receipt.code, peer: thread.peer_host },
    });
    done(ctx, env, `holder_reply_rejected:${env.receipt.code}`);
  } else done(ctx, env, "receipt_for_unknown_message");
}
