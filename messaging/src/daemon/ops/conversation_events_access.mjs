// Who may call conversation.events.append / subscribe, and which conversation a handle names.
// A caller is a session (the full tuple: a participant, or a lineage predecessor's replacement) or the
// operator (no tuple, manage_obligations: the same trust as `agent nudge --operator`).

import { TightbeamError } from "../../protocol/envelope.mjs";
import { ID_PREFIXES } from "../../protocol/ids.mjs";
import { refreshAuthority } from "./registry.mjs";
import { predecessorEndpointIds, validatedEndpoint } from "./thread_list.mjs";

const CONVERSATION_PREFIX = ID_PREFIXES.conversation;
const HANDLE_PATTERN = /^[0-9a-f]{8,32}$/;
const TUPLE_FIELDS = ["principal_id", "endpoint_id", "process_generation"];

const malformed = (field, message, reason) =>
  new TightbeamError(
    "malformed_request",
    message,
    reason ? { field, reason } : { field },
  );
const denied = (reason, message) =>
  new TightbeamError("permission_denied", message, {
    field: "conversation_id",
    reason,
  });

/** Rejects non-objects and fields outside `allowed`; returns the payload. */
export function requireFields(op, payload, allowed) {
  if (!payload || typeof payload !== "object" || Array.isArray(payload))
    throw malformed("payload", `${op} payload must be an object`);
  const unknown = Object.keys(payload).find((key) => !allowed.includes(key));
  if (unknown !== undefined)
    throw malformed(unknown, `${op} does not accept ${unknown}`);
  return payload;
}

/** The handle (hex, 8-32 chars) and session tuple (or null for the operator) every conversation.events request carries. */
export function parseCaller(payload) {
  const raw =
    typeof payload.conversation_id === "string" ? payload.conversation_id : "";
  const handle = raw.startsWith(CONVERSATION_PREFIX)
    ? raw.slice(CONVERSATION_PREFIX.length)
    : raw;
  if (!HANDLE_PATTERN.test(handle))
    throw malformed(
      "conversation_id",
      "conversation_id must be a conversation id or a handle of at least 8 hex characters",
    );
  const present = TUPLE_FIELDS.filter((field) => payload[field] !== undefined);
  if (present.length === 0) return { handle, tuple: null };
  const missing = TUPLE_FIELDS.find((field) => payload[field] === undefined);
  if (missing)
    throw malformed(
      missing,
      "a session call needs principal_id, endpoint_id and process_generation together",
    );
  const {
    principal_id: principalId,
    endpoint_id: endpointId,
    process_generation: processGeneration,
  } = payload;
  if (
    typeof principalId !== "string" ||
    typeof endpointId !== "string" ||
    !Number.isInteger(processGeneration) ||
    processGeneration < 1
  ) {
    throw malformed(
      "principal_id",
      "principal_id and endpoint_id must be strings and process_generation a positive integer",
    );
  }
  return { handle, tuple: { principalId, endpointId, processGeneration } };
}

function requirePermission(connection, permission) {
  if (!connection.permissions.has(permission))
    throw new TightbeamError(
      "permission_denied",
      `missing required permission: ${permission}`,
    );
}

/** Checks the caller's permission and, for a session, its tuple. Returns `{ operator: true }` or `{ operator: false, endpoint }`. */
export function authorizeCaller(db, connection, tuple) {
  if (!tuple) {
    requirePermission(connection, "manage_obligations");
    return { operator: true };
  }
  requirePermission(connection, "register_endpoints");
  validatedEndpoint(db, connection, tuple);
  const row = db
    .prepare("SELECT provider_session_id, runtime FROM endpoints WHERE id = ?")
    .get(tuple.endpointId);
  return {
    operator: false,
    endpoint: {
      id: tuple.endpointId,
      sessionId: row.provider_session_id ?? tuple.endpointId,
      runtime: row.runtime ?? null,
    },
  };
}

/** The one conversation of the caller's app that `handle` names: a full id, or a unique prefix. */
export function resolveConversation(db, appId, handle) {
  const full = `${CONVERSATION_PREFIX}${handle}`;
  if (
    db
      .prepare(
        "SELECT 1 FROM conversations WHERE id = ? AND created_by_app_id = ?",
      )
      .get(full, appId)
  )
    return full;
  const matches = db
    .prepare(
      "SELECT id FROM conversations WHERE id > ? AND id < ? AND created_by_app_id = ? LIMIT 2",
    )
    .all(full, `${full}g`, appId); // ids are hex, so every id with this prefix sorts below prefix + "g"
  if (matches.length === 0)
    throw new TightbeamError(
      "conversation_unknown",
      "no conversation matches this handle",
      { field: "conversation_id", reason: "conversation_not_found" },
    );
  if (matches.length > 1)
    throw malformed(
      "conversation_id",
      "the handle matches more than one conversation; use more characters",
      "handle_ambiguous",
    );
  return matches[0].id;
}

// The participation rule of thread_list.mjs participationLinks (sender, delivery, custody, reply binding), asked of
// one conversation. Never remembered: a takeover moves unread deliveries to the replacement, which ends the old
// endpoint's part in the conversation.
function participates(db, conversationId, ids) {
  const marks = ids.map(() => "?").join(", ");
  const args = [conversationId, ...ids];
  return Boolean(
    db
      .prepare(
        `SELECT EXISTS (SELECT 1 FROM obligations WHERE conversation_id = ? AND custodian_endpoint_id IN (${marks}))
           OR EXISTS (SELECT 1 FROM messages m JOIN deliveries d ON d.message_id = m.id WHERE m.conversation_id = ? AND d.endpoint_id IN (${marks}))
           OR EXISTS (SELECT 1 FROM messages m JOIN message_effects me ON me.message_id = m.id
                       WHERE m.conversation_id = ? AND json_extract(me.effect_payload, '$.declaration.sender_endpoint_id') IN (${marks}))
           OR EXISTS (SELECT 1 FROM reply_bindings WHERE conversation_id = ? AND target_endpoint_id IN (${marks})) AS yes`,
      )
      .get(...args, ...args, ...args, ...args).yes,
  );
}

/** Throws unless the session's endpoint, or a lineage predecessor it replaced, takes part in the conversation now. */
export function requireParticipant(db, { appId, endpoint, conversationId }) {
  const ids = [endpoint.id, ...predecessorEndpointIds(db, appId, endpoint.id)];
  if (!participates(db, conversationId, ids))
    throw denied(
      "not_a_participant",
      "the caller is not a participant in this conversation",
    );
}

/** Throws unless `record`'s caller could subscribe again right now: same credential, grants, process generation and participation. */
export function requireStillSubscribable(db, record) {
  refreshAuthority(db, record.connection);
  const caller = authorizeCaller(db, record.connection, record.tuple);
  if (!caller.operator)
    requireParticipant(db, {
      appId: record.appId,
      endpoint: caller.endpoint,
      conversationId: record.conversationId,
    });
}

export const operatorTypeNotAllowed = (type) =>
  denied(
    "operator_type_not_allowed",
    `the operator may append only interrupt_requested, not ${type}`,
  );
