// Pushes a committed conversation event to the connections subscribed to its conversation. Called right
// after the append's COMMIT in the same tick, so a subscriber sees every event once, in seq order: its
// record keeps the last seq it was sent and skips anything at or below it. A connection more than 1 MiB
// behind is dropped and closed; it resubscribes from its cursor. Each push is authorized as a fresh subscribe
// would be, so a revoked grant, replaced credential, or lost participation ends the subscription before the next
// event. Nothing is logged per frame.

import { TightbeamError } from "../protocol/envelope.mjs";
import { requireStillSubscribable } from "./ops/conversation_events_access.mjs";

export const CONVERSATION_SUBSCRIBER_MAX_BUFFER = 1024 * 1024;

export const isBackedUp = (connection) =>
  connection.writableLength() > CONVERSATION_SUBSCRIBER_MAX_BUFFER;

/** Closes a connection that does not drain; it resubscribes from its cursor. */
export function dropSlow({ eventBus, logger }, record) {
  eventBus?.dropConversationSubscriber(record);
  logger?.warn?.({
    event: "conversation_subscriber_dropped",
    app_id: record.appId,
    params: {
      conversation_id: record.conversationId,
      last_seq: record.lastSeq,
    },
  });
  record.connection.close();
}

// Closed, not just dropped, so the subscriber learns why when it resubscribes instead of waiting for nothing.
function dropRevoked({ eventBus, logger }, record, error) {
  eventBus.dropConversationSubscriber(record);
  logger?.warn?.({
    event: "conversation_subscriber_revoked",
    app_id: record.appId,
    params: { conversation_id: record.conversationId },
    code: error.code,
    reason: error.details?.reason,
  });
  record.connection.close();
}

function deliver(context, record, envelope) {
  if (envelope.seq <= record.lastSeq) return;
  try {
    if (isBackedUp(record.connection)) {
      dropSlow(context, record);
      return;
    }
    requireStillSubscribable(context.db, record);
    record.connection.pushEvent("conversation.event", envelope);
    record.lastSeq = envelope.seq;
  } catch (err) {
    if (err instanceof TightbeamError) {
      dropRevoked(context, record, err);
      return;
    }
    context.eventBus.dropConversationSubscriber(record);
    context.logger?.warn?.({
      event: "conversation_push_failed",
      app_id: record.appId,
      message: err.message,
    });
    record.connection.close(); // it missed an event: it must resubscribe, not wait on a healthy-looking socket
  }
}

export function publishConversationEvent(context, envelope) {
  for (const record of context.eventBus?.conversationSubscribers(
    envelope.conversation_id,
  ) ?? [])
    deliver(context, record, envelope);
}
