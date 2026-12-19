// lifecycle.operator_nudge (acad-48 T4): an operator, outside any session, writes a note to the work's
// current holder in the work's own conversation. A daemon note like the holder-retry and wake notes: it
// carries the reserved `operator-nudge:` key prefix and the `operator_nudge` notice, rides the ordinary
// delivery routing (an idle non-interactive holder is resumed, a dead one is resumed), and moves no
// custody and closes nothing. One note per (work, key): the same key again is a replay, not a second note.

import { TightbeamError } from "../../protocol/envelope.mjs";
import { generateId } from "../../protocol/ids.mjs";
import { withTransaction } from "../db.mjs";
import { requestContext } from "../held_request.mjs";
import { requireRecoverableRoot } from "../lifecycle_transition.mjs";
import { publish } from "../scheduled_wake_pass.mjs";
import { chainNodes } from "./lifecycle_view.mjs";
import {
  createDeliveriesForRecipients,
  insertMessage,
  payloadHash,
} from "./message_shared.mjs";
import { OPERATOR_NUDGE_KEY_PREFIX } from "./reserved_notice.mjs";
import { currentHolder, latestReplacement } from "./thread_owed_by.mjs";

const FIELDS = ["root_obligation_id", "body", "operator", "key"];

function parseRequest(payload) {
  if (!payload || typeof payload !== "object" || Array.isArray(payload))
    throw new TightbeamError(
      "malformed_request",
      "request is required and must be an object",
    );
  const unknown = Object.keys(payload).find((name) => !FIELDS.includes(name));
  if (unknown)
    throw new TightbeamError(
      "malformed_request",
      `lifecycle.operator_nudge declares "${unknown}", which is not part of its request contract`,
      { field: unknown },
    );
  for (const field of FIELDS.filter((name) => name !== "key")) {
    if (
      typeof payload[field] !== "string" ||
      payload[field].trim().length === 0
    )
      throw new TightbeamError(
        "malformed_request",
        `${field} is required and must be a non-empty string`,
        { field },
      );
  }
  if (
    payload.key !== undefined &&
    (typeof payload.key !== "string" || payload.key.trim().length === 0)
  )
    throw new TightbeamError(
      "malformed_request",
      "key must be a non-empty string when present",
      { field: "key" },
    );
  return payload;
}

const conflict = (reason, message) =>
  new TightbeamError("obligation_conflict", message, {
    field: "root_obligation_id",
    reason,
  });

// The open root's request and its holder: the deepest open node with a bound custodian, through lineage.
function holderOf(db, appId, root) {
  if (root.status !== "open")
    throw conflict(
      "work_closed",
      `work ${root.id} is already closed; there is nobody to nudge`,
    );
  const node = currentHolder(chainNodes(db, root.id));
  const work = requestContext(db, root);
  if (!node || !work)
    throw conflict("no_holder", `work ${root.id} has no holder to nudge`);
  return {
    work,
    endpointId: latestReplacement(db, appId, node.custodian_endpoint_id),
  };
}

function storedOperator(metadata) {
  try {
    return JSON.parse(metadata)?.operator ?? null;
  } catch {
    return null;
  }
}

// The note this key already wrote, as a replay (a retry after the work closed is still the same note), or null.
function storedNote(db, appId, { root, request, key, hash }) {
  const existing = db
    .prepare(
      "SELECT id, payload_hash, metadata FROM messages WHERE app_id = ? AND idempotency_key = ?",
    )
    .get(appId, key);
  if (!existing) return null;
  if (existing.payload_hash !== hash)
    throw new TightbeamError(
      "idempotency_collision",
      `key "${request.key}" was already used for a different nudge`,
      { field: "key" },
    );
  const to = db
    .prepare(
      "SELECT endpoint_id FROM deliveries WHERE message_id = ? ORDER BY id LIMIT 1",
    )
    .get(existing.id);
  return {
    root_obligation_id: root.id,
    conversation_id: root.conversation_id,
    holder_endpoint_id: to?.endpoint_id ?? null,
    operator: storedOperator(existing.metadata) ?? request.operator, // who wrote the note, not who retried
    message_id: existing.id,
    deliveries: 0,
    idempotent_replay: true,
    sent: null,
  };
}

function deliverNote(context, appId, request) {
  const { db } = context;
  const root = requireRecoverableRoot(db, {
    appId,
    rootObligationId: request.root_obligation_id,
  });
  const key = `${OPERATOR_NUDGE_KEY_PREFIX}${root.id}:${request.key ?? generateId("message")}`;
  const body = `Operator nudge from ${request.operator}: ${request.body}`;
  const hash = payloadHash({ key, body: request.body }); // the operator name is in the note, not in what makes a retry the same
  const stored = storedNote(db, appId, { root, request, key, hash });
  if (stored) return stored;
  const { work, endpointId } = holderOf(db, appId, root);
  const messageId = insertMessage(db, {
    conversationId: root.conversation_id,
    appId: work.opening.app_id,
    senderPrincipalId: work.opening.sender_principal_id,
    kind: "commit",
    body,
    metadata: { notice: "operator_nudge", operator: request.operator },
    idempotencyKey: key,
    hash,
    origin: "agent",
    inReplyToMessageId: work.opening.id,
  });
  const sent = createDeliveriesForRecipients(db, {
    conversationId: root.conversation_id,
    messageId,
    senderPrincipalId: work.opening.sender_principal_id,
    senderEndpointId: work.requesterEndpointId,
    recipientEndpointId: endpointId,
    stateRoot: context.stateRoot,
    logger: context.logger,
  });
  return {
    root_obligation_id: root.id,
    conversation_id: root.conversation_id,
    holder_endpoint_id: endpointId,
    operator: request.operator,
    message_id: messageId,
    deliveries: sent.liveDeliveries.length,
    idempotent_replay: false,
    sent,
  };
}

export const lifecycleOperatorNudgeOp = {
  name: "lifecycle.operator_nudge",
  allowedScopes: ["agent"],
  permission: "manage_obligations",
  handler(context, payload, connection) {
    const request = parseRequest(payload);
    const startedAt = Date.now();
    const params = {
      root_obligation_id: request.root_obligation_id,
      operator: request.operator,
      keyed: request.key !== undefined,
    };
    try {
      const { sent, ...result } = withTransaction(context.db, () =>
        deliverNote(context, connection.appId, request),
      );
      if (sent) publish(context, result.conversation_id, sent);
      context.logger?.info({
        event: "operator_nudge_committed",
        params,
        result: {
          message_id: result.message_id,
          holder_endpoint_id: result.holder_endpoint_id,
          deliveries: result.deliveries,
          idempotent_replay: result.idempotent_replay,
        },
        status: "ok",
        latency_ms: Date.now() - startedAt,
      });
      return { result };
    } catch (error) {
      context.logger?.warn({
        event: "operator_nudge_committed",
        params,
        result: {
          code: error?.code ?? "error",
          reason: error?.details?.reason ?? null,
        },
        status: "refused",
        latency_ms: Date.now() - startedAt,
      });
      throw error;
    }
  },
};
