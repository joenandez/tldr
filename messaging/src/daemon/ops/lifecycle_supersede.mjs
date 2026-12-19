// lifecycle.supersede (acad-48 T3): an operator, outside any session, links closed work to the open
// work that replaces it, so a follow-up on the old thread reaches the new holder. Administrative like
// lifecycle.operator_cancel: no message row and no notice, custody moves nowhere. One transaction: both
// roots are this application's (an unknown and a foreign root are indistinguishable), the old root is
// closed, the new root open, the old has no successor yet, and the link closes no cycle. The old
// root's requester joins the new thread (as handoff.offer admits a delegate) so it may write there.

import { TightbeamError } from "../../protocol/envelope.mjs";
import { withTransaction } from "../db.mjs";
import { requireRecoverableRoot } from "../lifecycle_transition.mjs";
import {
  reaches,
  supersededRequesters,
  supersessionOf,
} from "../supersession.mjs";

const FIELDS = ["old_root_obligation_id", "new_root_obligation_id", "operator"];

function parseRequest(payload) {
  if (!payload || typeof payload !== "object" || Array.isArray(payload))
    throw new TightbeamError(
      "malformed_request",
      "request is required and must be an object",
    );
  const unknown = Object.keys(payload).find((key) => !FIELDS.includes(key));
  if (unknown)
    throw new TightbeamError(
      "malformed_request",
      `lifecycle.supersede declares "${unknown}", which is not part of its request contract`,
      { field: unknown },
    );
  for (const field of FIELDS) {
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
  return payload;
}

const notAllowed = (reason, message) =>
  new TightbeamError("supersede_not_allowed", message, { reason });

// The first rule the pair breaks, or null. The cycle check precedes new_closed: closed work can only
// be reached again through a link, which is what a cycle is.
function refusalFor(db, { oldRoot, newRoot, sameRequester }) {
  const taken = supersessionOf(db, oldRoot.id);
  const broken = [
    [
      oldRoot.status === "open",
      "old_open",
      `work ${oldRoot.id} is still open; cancel or finish it before superseding it`,
    ],
    [
      oldRoot.accountable_principal_id !== newRoot.accountable_principal_id,
      "target_mismatch",
      `work ${newRoot.id} is held by another agent than ${oldRoot.id}; a replacement re-targets the same agent`,
    ],
    [
      !sameRequester,
      "requester_mismatch",
      `work ${newRoot.id} was asked for by another agent than ${oldRoot.id}; a replacement is the same requester's`,
    ],
    [
      reaches(db, newRoot.id, oldRoot.id),
      "cycle",
      `work ${newRoot.id} already leads back to ${oldRoot.id}`,
    ],
    [
      newRoot.status !== "open",
      "new_closed",
      `work ${newRoot.id} is closed; a successor must be open`,
    ],
    [
      Boolean(taken),
      "has_successor",
      `work ${oldRoot.id} was already superseded by ${taken?.new_root_id}`,
    ],
  ].find(([hit]) => hit);
  return broken ? notAllowed(broken[1], broken[2]) : null;
}

// Who asked for the old work: the sender of its open message (a root's accountable principal is the holder's).
function requesterOf(db, rootId) {
  const row = db
    .prepare(
      `SELECT m.sender_principal_id AS principal_id, json_extract(me.effect_payload, '$.declaration.sender_endpoint_id') AS endpoint_id
         FROM message_effects me JOIN messages m ON m.id = me.message_id
        WHERE me.effect = 'open' AND me.obligation_id = ?`,
    )
    .get(rootId);
  if (!row?.principal_id)
    throw new TightbeamError(
      "obligation_conflict",
      `work ${rootId} records no requester`,
      { reason: "no_requester" },
    );
  return row;
}

function link(context, appId, request) {
  const { db } = context;
  const oldRoot = requireRecoverableRoot(db, {
    appId,
    rootObligationId: request.old_root_obligation_id,
  });
  const newRoot = requireRecoverableRoot(db, {
    appId,
    rootObligationId: request.new_root_obligation_id,
  });
  const existing = supersessionOf(db, oldRoot.id);
  const base = {
    old_root_obligation_id: oldRoot.id,
    new_root_obligation_id: newRoot.id,
    conversation_id: newRoot.conversation_id,
  };
  if (existing?.new_root_id === newRoot.id)
    return {
      ...base,
      operator: existing.operator,
      source: existing.source,
      created_at: existing.created_at,
      idempotent_replay: true,
    };
  const requester = requesterOf(db, oldRoot.id);
  const sameRequester =
    requester.principal_id === requesterOf(db, newRoot.id).principal_id;
  const refusal = refusalFor(db, { oldRoot, newRoot, sameRequester });
  if (refusal) throw refusal;
  const now = new Date().toISOString();
  const source = `operator_supersede:${request.operator}`;
  db.prepare(
    "INSERT INTO work_supersessions (old_root_id, new_root_id, app_id, source, operator, requester_principal_id, requester_endpoint_id, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
  ).run(
    oldRoot.id,
    newRoot.id,
    appId,
    source,
    request.operator,
    requester.principal_id,
    requester.endpoint_id ?? null,
    now,
  );
  // Everyone whose work led here (earlier hops too) may follow up on this thread.
  for (const { principal_id: principalId } of supersededRequesters(
    db,
    newRoot.id,
  ))
    db.prepare(
      "INSERT INTO conversation_participants (conversation_id, principal_id, role, added_at) VALUES (?, ?, NULL, ?) ON CONFLICT DO NOTHING",
    ).run(newRoot.conversation_id, principalId, now);
  return {
    ...base,
    operator: request.operator,
    source,
    created_at: now,
    admitted_principal_id: requester.principal_id,
    admitted_endpoint_id: requester.endpoint_id,
    idempotent_replay: false,
  };
}

export const lifecycleSupersedeOp = {
  name: "lifecycle.supersede",
  allowedScopes: ["agent"],
  permission: "manage_obligations",
  handler(context, payload, connection) {
    const request = parseRequest(payload);
    const startedAt = Date.now();
    const params = {
      old_root_obligation_id: request.old_root_obligation_id,
      new_root_obligation_id: request.new_root_obligation_id,
      operator: request.operator,
    };
    try {
      const result = withTransaction(context.db, () =>
        link(context, connection.appId, request),
      );
      context.logger?.info({
        event: "work_supersede_committed",
        params,
        result: { idempotent_replay: result.idempotent_replay },
        status: "ok",
        latency_ms: Date.now() - startedAt,
      });
      return { result };
    } catch (error) {
      context.logger?.warn({
        event: "work_supersede_committed",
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
