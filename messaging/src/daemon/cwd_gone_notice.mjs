// Tells the sending agent when a wake was refused because the target's folder
// is gone. Kept out of lifecycle_transition.mjs, whose line count
// is ratcheted; it only reads from that module, never the other way round.
import path from "node:path";

import { withTransaction } from "./db.mjs";
import {
  CANCEL_NOTICE_ROUTE_REASON,
  closedWorkNoticeSql,
  DELEGATION_NOTICE_ROUTE_REASON,
  insertEffectRow,
  REPLACEMENT_NOTICE_ROUTE_REASON,
  senderEndpointOfMessage,
} from "./lifecycle_transition.mjs";
import {
  createDeliveriesForRecipients,
  DEFAULT_RESUME_STALE_AFTER_MS,
  insertMessage,
  newestLineageEndpointId,
  payloadHash,
  pushLiveDeliveryEvents,
  withIdempotency,
} from "./ops/message_shared.mjs";
import { publishPresentation } from "./ops/listener_operations.mjs";

// Daemon-written marker on this notice's effect row. A client cannot forge it:
// commits build the payload from their validated declaration, never from it.
// Every daemon notice carries one (any value), and none is ever noticed.
const CWD_GONE = "cwd_gone";

// The sender's endpoint as the notice must reach it: the newest lineage
// replacement of the one the effect audit names, or null when none is recorded.
function senderEndpointNow(db, messageId) {
  const sent = senderEndpointOfMessage(db, messageId);
  if (!sent) return null;
  return (
    db
      .prepare("SELECT id, principal_id, state FROM endpoints WHERE id = ?")
      .get(newestLineageEndpointId(db, sent.endpoint_id)) ?? null
  );
}

// Why no notice is staged (null: stage it). Daemon notices, mail with no
// recorded or no open sender endpoint, and mail from the refused endpoint's
// own endpoint are never noticed. Another session of the same agent is: it is not
// the one that could not be woken, and nobody else would tell it.
function skipReason(db, request, recipient) {
  const isNotice = db
    .prepare(
      "SELECT 1 AS yes FROM message_effects WHERE message_id = ? AND json_extract(effect_payload, '$.notice') IS NOT NULL",
    )
    .get(request.message_id);
  const toTarget = recipient?.id === request.endpoint_id;
  // Read at the target: it was delivered, so there is nothing to tell.
  // The unary + keeps SQLite 3.54 on the message index; it would otherwise walk the endpoint's read history.
  const read = db
    .prepare(
      "SELECT 1 AS yes FROM deliveries WHERE message_id = ? AND endpoint_id = ? AND +read_at IS NOT NULL",
    )
    .get(request.message_id, request.endpoint_id);
  const reasons = [
    [read, "message_was_read"],
    [isNotice, "message_is_a_notice"],
    [!recipient, "no_sender_endpoint"],
    [recipient?.state === "closed", "sender_endpoint_closed"],
    [toTarget, "sender_is_target"],
  ];
  return reasons.find(([hit]) => hit)?.[1] ?? null;
}

// The body names the folder only when the recorded path is absolute.
function noticeBody(authorityReference) {
  const where =
    typeof authorityReference === "string" &&
    path.isAbsolute(authorityReference)
      ? ` to the agent session in ${authorityReference}: that folder no longer exists`
      : ": the agent session's folder no longer exists";
  return `Your message was not delivered${where}. Nothing was started. Send to the agent's live session instead.`;
}

/** What a sender is told when the daemon gave up on waking the session for `cause`; `unread`: the message still waits there. */
const notWokenNotice = ({
  reason,
  cause,
  unread = false,
  agentName = null,
}) => ({
  reason,
  event: `resume.${reason}_sender_notified`,
  unread,
  body: unread
    ? `Your message is waiting unread: it did not wake the agent session, because ${cause}. The session may still read it later, so sending it again could have it handled twice.`
    : `Your message was not delivered to the agent session, because ${cause}.${agentName ? ` To reach the agent now, send it to academy:${agentName}: that starts a new session.` : ""}`,
});

// Mail that never asks for a wake: nobody is waiting on one, so its sender is not told of a missing one.
const WAKE_FREE_ROUTES = [
  DELEGATION_NOTICE_ROUTE_REASON,
  REPLACEMENT_NOTICE_ROUTE_REASON,
  CANCEL_NOTICE_ROUTE_REASON,
  "recovery.switch",
];

/**
 * The mail nothing will read now that the daemon gave up on the request's wake: its own message, and, when the endpoint has
 * no session yet (a replacement that never started), the other mail it holds. An endpoint with a session gets a wake per
 * message instead (the successor pass), each with its own ending. Mail that pass would not wake for (past the stale window,
 * closed work, already read by this agent) is left out: a notice may itself wake its sender.
 */
function strandedMail(db, { request, staleAfterMs }) {
  return db
    .prepare(
      `SELECT d.message_id, MAX(d.state != 'failed') AS unread
         FROM deliveries d JOIN endpoints e ON e.id = d.endpoint_id
        WHERE d.endpoint_id = ? AND d.read_at IS NULL
          AND (d.message_id = ? OR (e.provider_session_id IS NULL AND d.state != 'failed' AND d.created_at >= ?
            AND COALESCE(d.route_reason, '') NOT IN (${WAKE_FREE_ROUTES.map(() => "?").join(", ")}) AND NOT ${closedWorkNoticeSql("d")}
            AND NOT EXISTS (SELECT 1 FROM deliveries handled JOIN endpoints own ON own.id = handled.endpoint_id
                             WHERE handled.message_id = d.message_id AND handled.read_at IS NOT NULL AND own.principal_id = e.principal_id)))
          AND NOT EXISTS (SELECT 1 FROM resume_requests live WHERE live.message_id = d.message_id AND live.endpoint_id = d.endpoint_id AND live.state IN ('pending', 'claimed'))
        GROUP BY d.message_id`,
    )
    .all(
      request.endpoint_id,
      request.message_id,
      new Date(Date.now() - staleAfterMs).toISOString(),
      ...WAKE_FREE_ROUTES,
    );
}

/**
 * Stages the one notice an agent sender gets when its message could not wake
 * the target because the target's folder (the request's authority_reference)
 * is gone. Only a message with a sender endpoint recorded in its effect audit
 * qualifies (scheduled wakes and other daemon-authored mail have none), and
 * the sender endpoint must still be open. The
 * notice is authored by the unreachable target and answers the lost message in
 * its conversation, delivered like the scheduled-wake notice to an agent
 * requester: to that one endpoint (its newest lineage replacement), never to
 * the target's principal or any other participant, since a row there would
 * wake the dead folder again. Once per message, and never about a notice.
 * `messageId` is the message that was not read: the request's own, or other mail
 * the same endpoint holds.
 * Returns `{ skipped: reason }` when it stages nothing.
 *
 * A wake ended for another reason (a usage limit) passes its own
 * `reason` and `body`; the key, the skip rules and the delivery are the same.
 */
export function stageCwdGoneSenderNotice(
  context,
  { requestId, messageId = null, reason = CWD_GONE, body: givenBody = null },
) {
  const { db } = context;
  const request = db
    .prepare(
      `SELECT r.id, r.endpoint_id, r.principal_id, m.conversation_id, m.id AS message_id, r.authority_reference, m.app_id
       FROM resume_requests r JOIN messages m ON m.id = COALESCE(?, r.message_id)
      WHERE r.id = ? AND r.state = 'failed' AND m.origin = 'agent' AND m.origin_channel_route_id IS NULL`,
    )
    .get(messageId, requestId);
  if (!request) return { skipped: "not_an_agent_message" };
  const recipient = senderEndpointNow(db, request.message_id);
  const skipped = skipReason(db, request, recipient);
  if (skipped) return { skipped };
  const recipientEndpointId = recipient.id;

  const body = givenBody ?? noticeBody(request.authority_reference);
  const key = `resume-failure:${request.message_id}`;
  const hash = payloadHash({
    body,
    in_reply_to_message_id: request.message_id,
    [reason]: true,
  });
  return withIdempotency(
    db,
    { appId: request.app_id, idempotencyKey: key, hash },
    () => {
      const messageId = insertMessage(db, {
        conversationId: request.conversation_id,
        appId: request.app_id,
        senderPrincipalId: request.principal_id,
        kind: "commit",
        body,
        metadata: {},
        idempotencyKey: key,
        hash,
        origin: "agent",
        inReplyToMessageId: request.message_id,
      });
      insertEffectRow(db, {
        messageId,
        effect: { type: "none", sender_endpoint_id: request.endpoint_id },
        obligationId: null,
        obligationGeneration: null,
        notice: reason,
        now: new Date().toISOString(),
      });
      const { liveDeliveries, presentations } = createDeliveriesForRecipients(
        db,
        {
          conversationId: request.conversation_id,
          messageId,
          senderPrincipalId: request.principal_id,
          senderEndpointId: request.endpoint_id,
          recipientEndpointId,
          stateRoot: context.stateRoot,
          logger: context.logger,
        },
      );
      return {
        message_id: messageId,
        conversation_id: request.conversation_id,
        delivery_count: liveDeliveries.length,
        liveDeliveries,
        presentations,
      };
    },
  );
}

// Already-handled outcomes are info; anything that left the sender unnotified is a warning.
const QUIET_GONE_CWD_REASONS = new Set([
  "delivery_not_failed_here",
  "already_noticed",
]);
export function logGoneCwdNotice(context, request, outcome) {
  const {
    status,
    event = "resume.cwd_refused_sender_notified",
    ...result
  } = outcome;
  const level = QUIET_GONE_CWD_REASONS.has(result.reason) ? "info" : "warn";
  context.logger?.[level]?.({
    event,
    params: {
      resume_request_id: request.id,
      endpoint_id: request.endpoint_id,
      message_id: request.message_id,
    },
    result,
    status,
  });
}

// After commit, as for any reply: inbox events, and every presentation staged
// for a parked listener (unpublished, it is missed at its ack deadline).
export function noticeSenderOfGoneCwd(
  context,
  request,
  { reason, body, event } = {},
) {
  const log = (outcome) =>
    logGoneCwdNotice(context, request, { ...outcome, event });
  try {
    const notice = withTransaction(context.db, () =>
      stageCwdGoneSenderNotice(context, {
        requestId: request.id,
        messageId: request.message_id,
        reason,
        body,
      }),
    );
    if (notice.liveDeliveries?.length) {
      pushLiveDeliveryEvents(context, {
        conversationId: notice.conversation_id,
        liveDeliveries: notice.liveDeliveries,
      });
    }
    for (const presentation of notice.presentations ?? [])
      publishPresentation(context, presentation);
    if (notice.liveDeliveries?.length > 0) {
      const notified = notice.liveDeliveries.map(
        (delivery) => delivery.endpoint_id,
      );
      log({
        status: "notified",
        notice_message_id: notice.message_id,
        notified_endpoint_ids: notified,
      });
    } else if (notice.idempotent_replay) {
      log({ status: "skipped", reason: "already_noticed" });
    } else {
      log({
        status: "skipped",
        reason: notice.skipped ?? "no_open_sender_endpoint",
      });
    }
  } catch (error) {
    // A key taken by different content means this message was already noticed.
    if (error.code === "idempotency_collision") {
      log({ status: "skipped", reason: "already_noticed" });
      return;
    }
    context.logger?.warn({
      event: "resume_cwd_gone_notice_unavailable",
      resume_request_id: request.id,
      code: error.code,
      message: error.message,
    });
  }
}

// The daemon gave up on this endpoint's wake: every agent whose mail nothing will read there now is told (strandedMail).
export function tellSendersNotWoken(
  context,
  request,
  { reason, cause, agentName },
) {
  const staleAfterMs =
    context.resumeStaleAfterMs ?? DEFAULT_RESUME_STALE_AFTER_MS;
  for (const { message_id, unread } of strandedMail(context.db, {
    request,
    staleAfterMs,
  }))
    noticeSenderOfGoneCwd(
      context,
      { ...request, message_id },
      notWokenNotice({ reason, cause, unread: unread === 1, agentName }),
    );
}
