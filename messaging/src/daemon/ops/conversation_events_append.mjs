// conversation.events.append: one event onto a conversation's stream, stored at the next seq and pushed to
// that conversation's subscribers after the commit. The handler is synchronous, so no other request runs
// between the commit and the push. See .spectre/features/conversation-events/contract.md.

import { withTransaction } from "../db.mjs";
import {
  appendedEvent,
  deltaKey,
  insertEvent,
  messageLanded,
} from "../conversation_events.mjs";
import { EVENT_TYPES, validateEvent } from "../conversation_event_types.mjs";
import { publishConversationEvent } from "../conversation_event_feed.mjs";
import { TightbeamError } from "../../protocol/envelope.mjs";
import {
  authorizeCaller,
  operatorTypeNotAllowed,
  parseCaller,
  requireFields,
  requireParticipant,
  resolveConversation,
} from "./conversation_events_access.mjs";

const shown = (value) =>
  typeof value === "string" ? value.slice(0, 64) : null; // a refused request's own text is never logged whole
const FIELDS = [
  "conversation_id",
  "type",
  "payload",
  "append_id",
  "principal_id",
  "endpoint_id",
  "process_generation",
];

function parseRequest(payload) {
  requireFields("conversation.events.append", payload, FIELDS);
  validateEvent(payload.type, payload.payload);
  const { append_id: appendId = null } = payload;
  if (
    payload.append_id !== undefined &&
    (typeof appendId !== "string" || !/^[\w.:-]{1,64}$/.test(appendId))
  )
    throw new TightbeamError(
      "malformed_request",
      "append_id must be 1 to 64 letters, digits, or . _ : - when present",
      { field: "append_id" },
    );
  return {
    ...parseCaller(payload),
    type: payload.type,
    body: payload.payload,
    appendId,
  };
}

function requireWriter(db, connection, { caller, conversationId, type }) {
  if (caller.operator) {
    if (!EVENT_TYPES[type].operator) throw operatorTypeNotAllowed(type);
    return;
  }
  requireParticipant(db, {
    appId: connection.appId,
    endpoint: caller.endpoint,
    conversationId,
  });
}

// { event, replayed }: a retry of an append whose ack was lost stores nothing and is not pushed again.
function store(db, event) {
  return withTransaction(db, () => {
    const stored = appendedEvent(db, event);
    if (stored) return { event: stored, replayed: true };
    const key = deltaKey(event.type, event.payload);
    if (key !== null && messageLanded(db, event.conversationId, key)) {
      throw new TightbeamError(
        "obligation_conflict",
        `message_key "${key}" already landed as a message; its deltas are history`,
        { field: "payload.message_key", reason: "message_landed" },
      );
    }
    return { event: insertEvent(db, event), replayed: false };
  });
}

function append(context, connection, request) {
  const { db } = context;
  const caller = authorizeCaller(db, connection, request.tuple);
  const conversationId = resolveConversation(
    db,
    connection.appId,
    request.handle,
  );
  requireWriter(db, connection, { caller, conversationId, type: request.type });
  const { event, replayed } = store(db, {
    conversationId,
    session: caller.endpoint,
    type: request.type,
    payload: request.body,
    appendId: request.appendId,
  });
  if (!replayed) publishConversationEvent(context, event);
  return { event, idempotent_replay: replayed };
}

export const conversationEventsAppendOp = {
  name: "conversation.events.append",
  allowedScopes: ["agent"],
  permission: null, // a session needs register_endpoints, the operator manage_obligations (conversation_events_access.mjs)
  handler(context, payload, connection) {
    const startedAt = performance.now();
    const params = {
      conversation_id: shown(payload?.conversation_id),
      type: shown(payload?.type),
      operator: payload?.endpoint_id === undefined,
    };
    try {
      const result = append(context, connection, parseRequest(payload));
      // Deltas stream at up to ~10/s per turn: no line each. Every other event, and every refusal, is logged.
      const quiet = result.event.type === "message_delta";
      if (quiet) return { result, quiet };
      context.logger?.info({
        event: "conversation_events_append",
        params,
        result: {
          seq: result.event.seq,
          idempotent_replay: result.idempotent_replay,
        },
        status: "ok",
        latency_ms: Math.round(performance.now() - startedAt),
      });
      return { result };
    } catch (error) {
      context.logger?.warn({
        event: "conversation_events_append",
        params,
        status: "error",
        code: error?.code ?? "internal_error",
        reason: error?.details?.reason,
        latency_ms: Math.round(performance.now() - startedAt),
      });
      throw error;
    }
  },
};
