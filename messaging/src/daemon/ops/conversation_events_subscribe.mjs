// conversation.events.subscribe: replay a conversation's stored events after a cursor, then (when the
// replay fits) register the connection for every later event. The handler is synchronous: the replay is
// read and the subscriber registered in one tick, so no append lands between them and the subscriber
// misses nothing and sees nothing twice. See .spectre/features/conversation-events/contract.md.

import { dropSlow, isBackedUp } from "../conversation_event_feed.mjs";
import { headSeq, replayEvents } from "../conversation_events.mjs";
import { TightbeamError } from "../../protocol/envelope.mjs";
import {
  authorizeCaller,
  parseCaller,
  requireFields,
  requireParticipant,
  resolveConversation,
} from "./conversation_events_access.mjs";

const FIELDS = [
  "conversation_id",
  "after_seq",
  "principal_id",
  "endpoint_id",
  "process_generation",
];

function parseRequest(payload) {
  requireFields("conversation.events.subscribe", payload, FIELDS);
  const afterSeq = payload.after_seq === undefined ? 0 : payload.after_seq;
  if (!Number.isSafeInteger(afterSeq) || afterSeq < 0)
    throw new TightbeamError(
      "malformed_request",
      "after_seq must be an integer >= 0 when present",
      { field: "after_seq" },
    );
  return { ...parseCaller(payload), afterSeq };
}

// A cursor past the head came from another state root: report it, never wait on it.
function readReplay(db, conversationId, afterSeq) {
  const headSeqNow = headSeq(db, conversationId);
  if (afterSeq > headSeqNow)
    return { headSeq: headSeqNow, events: [], more: false, stale: true };
  return {
    headSeq: headSeqNow,
    stale: false,
    ...replayEvents(db, conversationId, afterSeq),
  };
}

function subscribe(context, connection, request) {
  const { db, eventBus } = context;
  const caller = authorizeCaller(db, connection, request.tuple);
  const conversationId = resolveConversation(
    db,
    connection.appId,
    request.handle,
  );
  if (!caller.operator)
    requireParticipant(db, {
      appId: connection.appId,
      endpoint: caller.endpoint,
      conversationId,
    });
  eventBus?.unsubscribeConversation(connection, conversationId); // a new call always replaces the old subscription
  // A reader that keeps asking and never drains gets no further page: the same bound as a push.
  if (isBackedUp(connection)) {
    dropSlow(context, {
      connection,
      appId: connection.appId,
      conversationId,
      lastSeq: request.afterSeq,
    });
    throw new TightbeamError(
      "malformed_request",
      "this connection has over 1 MiB of unread replies; it was closed",
      { reason: "connection_backed_up" },
    );
  }
  const replay = readReplay(db, conversationId, request.afterSeq);
  const live = !replay.more && !replay.stale && Boolean(eventBus);
  if (live)
    eventBus.subscribeConversation({
      connection,
      appId: connection.appId,
      conversationId,
      tuple: request.tuple,
      lastSeq: replay.headSeq,
    });
  return {
    conversation_id: conversationId,
    head_seq: replay.headSeq,
    events: replay.events,
    more: replay.more,
    subscribed: live,
  };
}

export const conversationEventsSubscribeOp = {
  name: "conversation.events.subscribe",
  allowedScopes: ["agent"],
  permission: null, // a session needs register_endpoints, the operator manage_obligations (conversation_events_access.mjs)
  handler(context, payload, connection) {
    const startedAt = performance.now();
    const params = {
      conversation_id:
        typeof payload?.conversation_id === "string"
          ? payload.conversation_id.slice(0, 64)
          : null,
      after_seq: Number.isSafeInteger(payload?.after_seq)
        ? payload.after_seq
        : null, // absent or refused; a refused value is never logged
      operator: payload?.endpoint_id === undefined,
    };
    try {
      const result = subscribe(context, connection, parseRequest(payload));
      context.logger?.info({
        event: "conversation_events_subscribe",
        params,
        result: {
          head_seq: result.head_seq,
          replayed: result.events.length,
          more: result.more,
          subscribed: result.subscribed,
        },
        status: "ok",
        latency_ms: Math.round(performance.now() - startedAt),
      });
      return { result };
    } catch (error) {
      context.logger?.warn({
        event: "conversation_events_subscribe",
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
