// Outbound: a claimed delivery -> the wire envelope (docs/cross-host.md section 2; design §5.2 + §15
// B2/M1.4). Reads the claim projection (`message.effect`, 33-D) and the thread map; one lifecycle.view
// only when a non-root effect id must be told from the root's own attempt.
import {
  globalId,
  isHostId,
} from "../../messaging/src/protocol/relay_wire.mjs";

const RESERVED_KEYS = new Set(["notice", "relay", "subject"]);
const FAILED_TEXT_MAX = 300;

export class Unforwardable extends Error {
  constructor(code, message) {
    super(message ?? code);
    this.code = code;
  }
}

// provider_session_id of a proxy: relay:<address>@<host_id>; the last @ splits.
export function parseProxy(providerSessionId) {
  const rest = String(providerSessionId ?? "").replace(/^relay:/, "");
  const at = rest.lastIndexOf("@");
  const host = rest.slice(at + 1);
  if (at < 1 || !isHostId(host)) return null;
  return { address: rest.slice(0, at), host };
}

// An effect names the root directly (close/cancel/none-on-open), or the root's own attempt
// (update), but never a delegation (A16): only the root's chain speaks for the request.
async function isRootLevel(ctx, thread, obligationId) {
  if (!thread?.root_id || typeof obligationId !== "string") return false;
  if (obligationId === thread.root_id) return true;
  const view = await ctx.daemon.request("lifecycle.view", {
    root_obligation_id: thread.root_id,
  });
  return (view.chains?.[0]?.attempts ?? []).some(
    (a) => a.obligation_id === obligationId,
  );
}

const inReplyTo = (ctx, localId) => {
  if (!localId) return null;
  return (
    ctx.map.inboundByLocal(localId)?.global_id ?? globalId(ctx.hostId, localId)
  );
};

function forwardedMetadata(metadata) {
  const kept = Object.fromEntries(
    Object.entries(metadata ?? {}).filter(([k]) => !RESERVED_KEYS.has(k)),
  );
  return Object.keys(kept).length > 0 ? { metadata: kept } : {};
}

// The envelope's effect, by the claimed message's effect type (handoff.* and anything unknown: none).
const EFFECTS = {
  open: () => ({ type: "open", completion_mode: "message_committed" }),
  update: () => ({ type: "update" }),
  "close.fulfilled": (e) => ({
    type: "close.fulfilled",
    outcome: e.outcome ?? "success",
  }),
  "close.cancelled": (e, m) => ({
    type: "close.cancelled",
    reason: e.reason || m.body.slice(0, 200) || "cancelled",
    ...(e.source ? { source: e.source } : {}),
  }),
};
const ROOT_TYPES = new Set(["update", "close.fulfilled", "close.cancelled"]);

function effectFor(type, { isOpen, root }, m) {
  if (type === "open") return isOpen ? EFFECTS.open() : { type: "none" };
  if (ROOT_TYPES.has(type))
    return root ? EFFECTS[type](m.effect, m) : { type: "update" };
  return { type: "none" }; // none, handoff.* and anything unknown travel as none
}

// A thread speaks with one address per side (the peer pins it, M3). A session that joins on this
// host, such as a local delegate (A16), is named in `display`, never in the address.
function fromAddress(m, thread) {
  const address =
    thread.local_address ??
    (m.sender_session_id ? `session:${m.sender_session_id}` : null);
  if (!address)
    throw new Unforwardable(
      "no_sender_address",
      "the sender has no session address",
    );
  return address;
}

// The thread a claimed message belongs to: an open creates it (requester side), anything else needs it.
function threadFor(ctx, { proxy, peer, m, envId }) {
  const known = ctx.map.threadByConversation(m.conversation_id);
  if (known) return known;
  if (m.effect?.type !== "open")
    throw new Unforwardable(
      "unknown_thread",
      "no thread is mapped for this conversation",
    );
  const row = {
    thread: globalId(ctx.hostId, m.conversation_id),
    conversation_id: m.conversation_id,
    root_id: m.effect.obligation_id,
    proxy_principal_id: proxy.principal_id,
    proxy_endpoint_id: proxy.endpoint_id,
    local_endpoint_id: m.sender_endpoint_id ?? null,
    local_address: m.sender_session_id
      ? `session:${m.sender_session_id}`
      : null,
    peer_host: peer.host,
    peer_address: peer.address,
    open_gid: envId,
    role: "requester",
  };
  ctx.map.putThread(row);
  return row;
}

function holderFailed(ctx, m, thread) {
  const reason = m.body
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, FAILED_TEXT_MAX)
    .replace(/[.\s]+$/, "");
  if (!thread.open_gid)
    throw new Unforwardable("no_open", "no opening message to answer");
  return {
    effect: { type: "update" },
    in_reply_to: thread.open_gid,
    root: true,
    body: `Remote holder failed: ${reason}. Cancel with agent cancel or request again.`,
  };
}

/**
 * @returns {{ skip: string } | { env: object, thread: object }}
 * Throws Unforwardable for a message that can never be forwarded.
 */
export async function buildEnvelope(ctx, proxy, claim) {
  const m = claim.message;
  const peer = parseProxy(proxy.provider_session_id);
  if (!peer) throw new Unforwardable("bad_proxy", "proxy address is malformed");
  const notice = m.metadata?.notice;
  if (notice && notice !== "holder_failed") return { skip: `notice:${notice}` };
  const envId = globalId(ctx.hostId, m.message_id);
  const thread = threadFor(ctx, { proxy, peer, m, envId });
  const type = m.effect?.type ?? "none";
  const isOpen = type === "open" && thread.open_gid === envId;
  const root =
    isOpen ||
    (ROOT_TYPES.has(type) &&
      (await isRootLevel(ctx, thread, m.effect.obligation_id)));
  const failed =
    notice === "holder_failed" ? holderFailed(ctx, m, thread) : null;
  const effect = failed?.effect ?? effectFor(type, { isOpen, root }, m);
  // B2: a root update is a reply (wake); a non-root update or close is progress, without in_reply_to.
  const progress = effect.type === "update" && !root && !failed;
  const env = {
    v: 1,
    id: envId,
    thread: thread.thread,
    from: {
      host: ctx.hostId,
      address: fromAddress(m, thread),
      ...(m.sender_display_name ? { display: m.sender_display_name } : {}),
    },
    to: { host: thread.peer_host, address: thread.peer_address },
    effect,
    in_reply_to:
      failed?.in_reply_to ??
      (progress ? null : inReplyTo(ctx, m.in_reply_to_message_id)),
    ...(isOpen && m.metadata?.subject ? { subject: m.metadata.subject } : {}),
    ...(isOpen && m.conversation_reason
      ? { reason: m.conversation_reason }
      : {}),
    body: failed?.body ?? m.body,
    ...forwardedMetadata(m.metadata),
    sent_at: m.created_at,
    root: failed?.root ?? root,
  };
  return { env, thread };
}
