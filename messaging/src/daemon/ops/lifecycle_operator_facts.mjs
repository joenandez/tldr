// The operator-only facts of a lifecycle.view chain (drive-liveness T5):
// when the work last moved, when its holder last reported, and what the
// scheduled-wake pass has done since. Pure reads; the plain view never calls this.
// Also message.operator_show, the operator's read-only by-id message read.

import { TightbeamError } from "../../protocol/envelope.mjs";
import { SCHEDULED_WAKE_ROUTE_REASON } from "../scheduled_wakes.mjs";
import { LIMIT_BACKOFF_OUTCOME } from "./resume_fail.mjs";
import { lastFailure } from "./operator_last_failure.mjs";
import { holderNoteVisibleSql } from "./reserved_notice.mjs";
import { stagedResolutionFacts } from "./staged_resolution_facts.mjs";

// A holder's progress on the work: an update (an ack is one), a delegate, a complete.
const PROGRESS_EFFECTS = ["update", "handoff.offer", "close.fulfilled"];

/** The `operator` request flag of lifecycle.view: absent or a boolean. */
export function withOperatorFlag(request) {
  if (request.operator !== undefined && typeof request.operator !== "boolean") {
    throw new TightbeamError(
      "malformed_request",
      "operator must be a boolean when present",
      { field: "operator" },
    );
  }
  return request;
}

const marks = (ids) => ids.map(() => "?").join(", ");

// The usage-limit hold (resume_fail.mjs holdClaimForLimit): a resume claim kept 'claimed' with
// outcome limit_backoff until the limit should be over. The earliest unexpired one on a message
// of this chain is when the work can next run.
function heldUntil(db, { conversationId, ids }) {
  if (ids.length === 0) return null;
  return (
    db
      .prepare(
        `SELECT MIN(c.lease_expires_at) AS at
           FROM claims c JOIN resume_requests r ON r.id = c.resource_id
          WHERE c.resource_type = 'resume_request' AND c.state = 'claimed' AND c.outcome = ?
            AND c.lease_expires_at > ? AND r.conversation_id = ?
            AND (r.message_id IN (SELECT message_id FROM message_effects WHERE obligation_id IN (${marks(ids)}))
              OR r.message_id IN (SELECT message_id FROM deliveries WHERE source_obligation_id IN (${marks(ids)})))`,
      )
      .get(
        LIMIT_BACKOFF_OUTCOME,
        new Date().toISOString(),
        conversationId,
        ...ids,
        ...ids,
      ).at ?? null
  );
}

/**
 * @param {{root: object, nodes: object[], attention: object|null}} chain the rows projectionForRoot already read
 * @returns {{updated_at: string, last_progress_at: string|null, held_until: string|null, wakes: {since_progress: number, next_at: string|null, last_reason: string|null}, attention: 'needs_attention'|null, staged_resolution: object|null, last_failure: {code: string, at: string}|null}}
 */
export function operatorFacts(db, { root, nodes, attention, logger }) {
  const ids = nodes.map((node) => node.id);
  const progress = ids.length
    ? db
        .prepare(
          `SELECT MAX(m.created_at) AS at FROM message_effects me JOIN messages m ON m.id = me.message_id
            WHERE me.effect IN (${marks(PROGRESS_EFFECTS)}) AND me.obligation_id IN (${marks(ids)})`,
        )
        .get(...PROGRESS_EFFECTS, ...ids).at
    : null;
  // A wake that fired and was not cancelled since: progress cancels every wake of its holder node
  // (an attempt, or a delegation parked by an update); wakes are keyed by node id, so every node is read.
  const live = ids.length
    ? db
        .prepare(
          `SELECT reason, wake_at, fired_at FROM scheduled_wakes
            WHERE attempt_id IN (${marks(ids)}) AND cancelled_at IS NULL ORDER BY wake_at, wake_id`,
        )
        .all(...ids)
    : [];
  const pending = live.filter((wake) => wake.fired_at === null);
  // Emissions, not rows: the one-hour re-wake reuses its row and sends another wake delivery. The route reason is a
  // literal so the read opts into deliveries_scheduled_wake: one root's wakes after a time, not a scan.
  const emitted = db
    .prepare(
      `SELECT COUNT(DISTINCT d.message_id) AS n FROM deliveries d JOIN messages m ON m.id = d.message_id
        WHERE ${holderNoteVisibleSql("m", [])} AND d.route_reason = '${SCHEDULED_WAKE_ROUTE_REASON}' AND d.source_obligation_id = ? AND d.created_at > ?`,
    )
    .get(root.id, progress ?? "").n;
  return {
    updated_at: nodes.reduce(
      (newest, node) => (node.updated_at > newest ? node.updated_at : newest),
      root.updated_at,
    ),
    last_progress_at: progress ?? null,
    held_until: heldUntil(db, { conversationId: root.conversation_id, ids }),
    wakes: {
      since_progress: emitted,
      next_at: pending[0]?.wake_at ?? null,
      last_reason: live.at(-1)?.reason ?? null,
    },
    attention: attention && root.status === "open" ? "needs_attention" : null,
    staged_resolution:
      root.status === "open" ? stagedResolutionFacts(db, root.id) : null,
    last_failure: lastFailure(db, { root, nodes, logger }),
  };
}

const SHORT_MESSAGE_ID = /^msg_[0-9a-f]{8,31}$/;

// message.operator_show: an operator, outside any session,
// reads one message by id: who wrote it (origin agent|inbound), when, and what.
// Strictly read-only: one SELECT, never message.read or message.receive (which
// mark read, claim, complete resumes and wake). Visible when the caller's app
// created the sender or a recipient, the same app trust as operator_cancel;
// any other id, existing or not, is the same refusal. A `msg_` + 8..31 hex
// prefix resolves to the one visible id it starts; two or more is
// message_ambiguous.
export const messageOperatorShowOp = {
  name: "message.operator_show",
  allowedScopes: ["agent"],
  permission: "read_inbox",
  handler(context, payload, connection) {
    const startedAt = Date.now();
    const messageId = payload?.message_id;
    if (typeof messageId !== "string" || messageId.length === 0) {
      throw new TightbeamError(
        "malformed_request",
        "message_id is required and must be a string",
        { field: "message_id" },
      );
    }
    // Agents cite 8-hex short ids: a prefix shorter than a full id resolves to
    // the one visible message it starts. A range on the primary key keeps the
    // index (LIKE is case-insensitive and would scan); '+1 on the last char'
    // is the exclusive upper bound, and hex ids never contain the next char.
    const isPrefix = SHORT_MESSAGE_ID.test(messageId);
    const upper =
      messageId.slice(0, -1) +
      String.fromCharCode(messageId.charCodeAt(messageId.length - 1) + 1);
    const rows = context.db
      .prepare(
        `SELECT m.id AS message_id, m.origin AS origin, m.created_at AS created_at,
                m.body AS body, m.conversation_id AS conversation_id
           FROM messages m
          WHERE ${isPrefix ? "m.id >= ? AND m.id < ?" : "m.id = ?"}
            AND (EXISTS (SELECT 1 FROM principals p WHERE p.id = m.sender_principal_id AND p.created_by_app_id = ?)
              OR EXISTS (SELECT 1 FROM deliveries d JOIN endpoints e ON e.id = d.endpoint_id
                           JOIN principals p ON p.id = e.principal_id
                          WHERE d.message_id = m.id AND p.created_by_app_id = ?))
          LIMIT 2`,
      )
      .all(
        ...(isPrefix ? [messageId, upper] : [messageId]),
        connection.appId,
        connection.appId,
      );
    const message = rows.length === 1 ? rows[0] : undefined;
    context.logger?.info?.({
      event: "operator_show",
      params: { message_id: messageId },
      result: { found: Boolean(message), origin: message?.origin ?? null },
      status: message ? "ok" : "refused",
      latency_ms: Date.now() - startedAt,
    });
    if (rows.length > 1) {
      throw new TightbeamError(
        "permission_denied",
        `message id prefix ${messageId} matches more than one message`,
        {
          field: "message_id",
          reason: "message_ambiguous",
          prefix: messageId,
          count: "2+",
        },
      );
    }
    if (!message) {
      throw new TightbeamError(
        "permission_denied",
        `no visible message ${messageId}`,
        { field: "message_id", reason: "message_not_found" },
      );
    }
    return { result: { ...message } };
  },
};
