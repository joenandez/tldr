// Send once (ac-jfv.326). An agent CLI message key is `agent:<verb>:<content>:<attempt>`: content
// digests the command as typed, attempt adds the per-call action id. A retry (a killed client, a
// masked success, a blind resend) has the same content and a new attempt, so the exact-key replay
// misses it. This module finds the message the same sender already committed with the same content,
// so the retry returns it instead of posting again.
//
// The rule: the same sender, the same content, committed in the last 15 min, in a thread nothing has
// moved in since. 15 min covers the longest retry chain seen (12-05: copies at +266 s and +889 s from
// the first). A thread that moved on (a reply, a fired wake) makes a repeat a new act: a re-park after
// its wake must schedule a new wake. Commit runs the lookup inside its BEGIN IMMEDIATE transaction, so
// two concurrent identical commands still store one message.

import { TightbeamError } from "../protocol/envelope.mjs";
import { reconstructResult } from "./lifecycle_transition.mjs";
import { requirePrincipal, resolveSendBranch } from "./ops/message_shared.mjs";

export const SEND_ONCE_WINDOW_MS = 15 * 60_000;

const CONTENT_KEY = /^(agent:[a-z-]+:[0-9a-f]{32}):[0-9a-f]{32}$/;

/** The earlier message this key's command already committed, or null. */
export function findEarlierSend(
  db,
  { appId, senderPrincipalId, idempotencyKey, now = Date.now() },
) {
  const content = CONTENT_KEY.exec(idempotencyKey)?.[1];
  if (!content) return null;
  // The range rides the UNIQUE (app_id, idempotency_key) index; ';' sorts right after ':'.
  return (
    db
      .prepare(
        `SELECT m.id, m.conversation_id, m.idempotency_key FROM messages m
          WHERE m.app_id = ? AND m.idempotency_key > ? AND m.idempotency_key < ?
            AND m.sender_principal_id = ? AND m.created_at >= ?
            AND NOT EXISTS (SELECT 1 FROM messages later
                             WHERE later.conversation_id = m.conversation_id AND later.rowid > m.rowid)
          ORDER BY m.rowid LIMIT 1`,
      )
      .get(
        appId,
        `${content}:`,
        `${content};`,
        senderPrincipalId,
        new Date(now - SEND_ONCE_WINDOW_MS).toISOString(),
      ) ?? null
  );
}

/**
 * Commit's write, unless this command was already sent: then the earlier message, flagged, and
 * nothing written. Runs inside commit's BEGIN IMMEDIATE transaction.
 */
export function sendOnce(context, keys, write) {
  const earlier = findEarlierSend(context.db, keys);
  if (!earlier) return write();
  context.logger?.info({
    event: "send_once_suppressed",
    params: { sender_principal_id: keys.senderPrincipalId },
    result: { message_id: earlier.id },
    status: "ok",
  });
  return {
    message_id: earlier.id,
    conversation_id: earlier.conversation_id,
    idempotent_replay: true,
    already_sent: true,
  };
}

/** The commit result for a command that was already sent. */
export function alreadySentResult(db, earlier) {
  return {
    ...reconstructResult(db, {
      messageId: earlier.id,
      conversationId: earlier.conversation_id,
      idempotentReplay: true,
    }),
    already_sent: true,
  };
}

/**
 * message.send_once: the read-only lookup the CLI asks before it resolves a recipient or creates a
 * conversation, so a retry allocates nothing. Commit repeats the check atomically.
 */
export const messageSendOnceOp = {
  name: "message.send_once",
  allowedScopes: ["agent"],
  permission: "send_as_principal",
  handler(context, payload, connection) {
    for (const field of ["sender_principal_id", "idempotency_key"]) {
      if (typeof payload?.[field] !== "string" || payload[field].length === 0)
        throw new TightbeamError(
          "malformed_request",
          `${field} is required and must be a non-empty string`,
          { field },
        );
    }
    const senderPrincipalId = payload.sender_principal_id;
    // A lookup is no wider than a send: the same sender-authority check commit makes.
    const sender = requirePrincipal(
      context.db,
      senderPrincipalId,
      "sender_principal_id",
    );
    if (resolveSendBranch(connection, sender) !== "agent")
      throw new TightbeamError(
        "permission_denied",
        "send_as_principal for this sender's authority is required",
      );
    const startedAt = Date.now();
    const earlier = findEarlierSend(context.db, {
      appId: connection.appId,
      senderPrincipalId,
      idempotencyKey: payload.idempotency_key,
    });
    context.logger?.info({
      event: "send_once_lookup",
      params: { sender_principal_id: senderPrincipalId },
      result: { already_sent: Boolean(earlier), message_id: earlier?.id },
      status: "ok",
      latency_ms: Date.now() - startedAt,
    });
    if (!earlier) return { result: { already_sent: false } };
    // same_attempt: this very call committed it (the CLI failed after its own commit), not an earlier one.
    return {
      result: {
        ...alreadySentResult(context.db, earlier),
        same_attempt: earlier.idempotency_key === payload.idempotency_key,
      },
    };
  },
};
