// The only `INSERT INTO messages`. Split out of message_shared.mjs (grandfathered, ratchet-only).

import { generateId } from "../../protocol/ids.mjs";
import { compactDeltas } from "../conversation_events.mjs";

/**
 * Inserts the canonical message row. `origin` is the author-origin axis
 * resolved from the caller's grant path (resolveSendBranch) and stored on
 * the row; the column's CHECK fails closed if anything outside
 * ('agent','inbound') is ever passed. Callers wrap this in withTransaction
 * alongside conversation resolution and delivery fan-out so a UNIQUE
 * (app_id, idempotency_key) violation rolls back every write in this
 * request, not just the message row (the state ownership contract §5;
 * the internal provenance record's Helm kernel.mjs idempotency-hit-suppression adaptation).
 */
export function insertMessage(
  db,
  {
    conversationId,
    appId,
    senderPrincipalId,
    kind,
    body,
    metadata,
    idempotencyKey,
    hash,
    origin,
    originChannelRouteId = null,
    inReplyToMessageId = null,
  },
) {
  const messageId = generateId("message");
  const now = new Date().toISOString();
  db.prepare(
    `INSERT INTO messages
      (id, conversation_id, app_id, sender_principal_id, kind, body, metadata, idempotency_key, payload_hash, created_at, origin, origin_channel_route_id, in_reply_to_message_id)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
  ).run(
    messageId,
    conversationId,
    appId,
    senderPrincipalId,
    kind,
    body,
    JSON.stringify(metadata ?? {}),
    idempotencyKey,
    hash,
    now,
    origin,
    originChannelRouteId,
    inReplyToMessageId,
  );
  compactDeltas(db, conversationId, metadata); // the message replaces its key's deltas, in this transaction
  return messageId;
}
