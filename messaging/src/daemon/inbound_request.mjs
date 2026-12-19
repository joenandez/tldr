// tldr-41 AC4: a user's top-level channel post is a request, like each reply in
// its thread (channel_reply_publish.mjs). When it reaches exactly one session and
// no open request already holds the thread, it opens work that session holds, so
// the wake can name the work id and the first ack resolves. Otherwise it stays
// the plain post the channel sent.

import { TightbeamError } from "../protocol/envelope.mjs";

/** An open root in the conversation with a live attempt holder, or null (as channel_reply_publish's openRequestHolder). */
export function openRequestRoot(db, conversationId) {
  return (
    db
      .prepare(
        `SELECT root.id FROM obligations root
           JOIN obligations attempt ON attempt.parent_id = root.id AND attempt.role = 'attempt' AND attempt.status = 'open'
           JOIN endpoints e ON e.id = attempt.custodian_endpoint_id
          WHERE root.conversation_id = ? AND root.role = 'root' AND root.status = 'open' AND e.state != 'closed'
          LIMIT 1`,
      )
      .get(conversationId) ?? null
  );
}

/** The open effect a channel's `none` post becomes, or null to keep it. */
export function inboundRequestEffect(
  db,
  {
    sendBranch,
    originChannelRouteId,
    effect,
    targetEndpointId,
    conversationId,
  },
) {
  const channelPost =
    sendBranch === "inbound" &&
    Boolean(originChannelRouteId) &&
    effect.type === "none";
  const toOneSession = channelPost && typeof targetEndpointId === "string";
  const eligible = toOneSession && !openRequestRoot(db, conversationId);
  const target = eligible
    ? db
        .prepare(
          "SELECT principal_id, created_by_app_id FROM endpoints WHERE id = ? AND state != 'closed'",
        )
        .get(targetEndpointId)
    : null;
  return target
    ? {
        // The open runs as the target's own app, as channel.reply.publish's does (binding.target_app_id).
        appId: target.created_by_app_id,
        type: "open",
        target_principal_id: target.principal_id,
        target_endpoint_id: targetEndpointId,
        completion_mode: "delivery_confirmed",
      }
    : null;
}

/**
 * The message commit's writer: the effect's own, or the request open when the
 * post qualifies. The result carries `inboundOpen` so the caller stamps the ack.
 */
export function applyCommitEffect(db, { applyByType, fields, inbound }) {
  const openEffect = inboundRequestEffect(db, {
    ...inbound,
    effect: fields.effect,
    conversationId: fields.conversationId,
  });
  if (!openEffect) return applyByType[fields.effect.type](db, fields);
  const result = applyInboundRequest(db, {
    applyOpen: applyByType.open,
    applyNone: applyByType.none,
    fields,
    openEffect,
    logger: fields.logger,
  });
  return { ...result, inboundOpen: openEffect };
}

/**
 * Applies the request open, or the plain post when the open is refused (its
 * checks run before any write, so nothing is left behind). Logged either way.
 */
export function applyInboundRequest(
  db,
  { applyOpen, applyNone, fields, openEffect, logger },
) {
  try {
    const { appId, ...effect } = openEffect;
    const result = applyOpen(db, { ...fields, appId, effect });
    logger?.info?.({
      event: "inbound_request_opened",
      params: {
        message_id: fields.messageId,
        endpoint_id: openEffect.target_endpoint_id,
      },
      result: { root_id: result.created.root_id },
      status: "ok",
    });
    return result;
  } catch (error) {
    if (!(error instanceof TightbeamError)) throw error;
    logger?.warn?.({
      event: "inbound_request_open_refused",
      params: {
        message_id: fields.messageId,
        endpoint_id: openEffect.target_endpoint_id,
      },
      result: { kept: "none" },
      status: "warn",
      error: error.code,
      message: error.message,
    });
    return applyNone(db, fields);
  }
}

/** The user ack the opened request owes, due 120 s after it arrived (as channel.reply.publish sets it). */
export function stampInboundAck(db, { rootId, messageId, endpointId, now }) {
  const delivery = db
    .prepare(
      "SELECT id FROM deliveries WHERE message_id = ? AND endpoint_id = ?",
    )
    .get(messageId, endpointId);
  db.prepare(
    "UPDATE obligations SET ack_due_at = ?, ack_message_id = ?, ack_delivery_id = ? WHERE id = ?",
  ).run(
    new Date(Date.parse(now) + 120_000).toISOString(),
    messageId,
    delivery?.id ?? null,
    rootId,
  );
}
