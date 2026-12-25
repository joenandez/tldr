// A held request's context (scheduled wakes): the attempt's root,
// the message that opened it, and the requester's endpoint.

import {
  createParentResultDelivery,
  newestLineageEndpointId,
} from "./ops/message_shared.mjs";

/**
 * The session a delegation reports to: the holder of the work it was split from, never the user
 * who opened the root. When that holder's work closed (its session died), the root's current holder.
 * Undefined when `nodeId` is not a delegation; null when nobody holds the work.
 */
export function delegatorEndpointId(db, nodeId) {
  const parent = db
    .prepare(
      `SELECT p.* FROM obligations o JOIN obligations p ON p.id = o.parent_id
        WHERE o.id = ? AND o.role = 'delegation'`,
    )
    .get(nodeId ?? null);
  if (!parent) return undefined;
  const current =
    parent.status === "open"
      ? null
      : db
          .prepare(
            "SELECT custodian_endpoint_id AS id FROM obligations WHERE parent_id = ? AND role = 'attempt' AND status = 'open'",
          )
          .get(rootOf(db, parent)?.id ?? null);
  return newestLineageEndpointId(
    db,
    current?.id ?? parent.custodian_endpoint_id,
  );
}

// The agent session whose message this one replies to; null for no reply or a user's channel message.
const askerEndpointId = (db, messageId) =>
  db
    .prepare(
      `SELECT json_extract(me.effect_payload, '$.declaration.sender_endpoint_id') AS id
         FROM messages m JOIN messages asked ON asked.id = m.in_reply_to_message_id
         JOIN message_effects me ON me.message_id = asked.id
        WHERE m.id = ? AND asked.origin_channel_route_id IS NULL`,
    )
    .get(messageId)?.id ?? null;

/**
 * A delegate's update (park, ask and slip included) reaches exactly the session that delegated the
 * work; its reply to another agent's question reaches the asker.
 */
export function routeDelegateUpdate(db, fields) {
  const { conversationId, messageId, senderPrincipalId, effect } = fields;
  const parentEndpointId =
    askerEndpointId(db, messageId) ??
    delegatorEndpointId(db, effect.obligation_id);
  const routed = createParentResultDelivery(db, {
    conversationId,
    messageId,
    senderPrincipalId,
    senderEndpointId: effect.sender_endpoint_id,
    parentEndpointId,
    stateRoot: fields.stateRoot,
    logger: fields.logger,
    ifParentExists: true,
  });
  if (routed.liveDeliveries.length === 0)
    fields.logger?.warn?.({
      event: "delegate_update_unrouted",
      params: {
        message_id: messageId,
        delegation_id: effect.obligation_id,
        parent_endpoint_id: parentEndpointId,
      },
      result: { recipient_count: 0 },
      status: "undeliverable",
    });
  return routed;
}

export const rootOf = (db, attempt) => {
  let node = attempt;
  while (node && node.role !== "root" && node.parent_id) {
    node = db
      .prepare("SELECT * FROM obligations WHERE id = ?")
      .get(node.parent_id);
  }
  return node?.role === "root" ? node : null;
};

// The attempt's root and the message that opened it, plus the requester's
// endpoint from that message's audit; null when no open message is recorded.
export function requestContext(db, attempt) {
  const root = attempt ? rootOf(db, attempt) : null;
  const opening = root
    ? db
        .prepare(
          `SELECT m.id, m.app_id, m.sender_principal_id, me.effect_payload
             FROM message_effects me JOIN messages m ON m.id = me.message_id
            WHERE me.obligation_id = ? AND me.effect = 'open' ORDER BY m.rowid LIMIT 1`,
        )
        .get(root.id)
    : null;
  if (!opening) return null;
  let requesterEndpointId = null;
  try {
    requesterEndpointId =
      JSON.parse(opening.effect_payload)?.declaration?.sender_endpoint_id ??
      null;
  } catch {
    // An unreadable audit leaves the requester unknown; the wake still goes out.
  }
  return { root, opening, requesterEndpointId };
}
