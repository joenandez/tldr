// A route whose consumer stopped draining it stays `active`, so every send kept making a
// copy that sat pending for the sweep's 24 h bound. Once the sweep has proven a route has no
// consumer (its newest settled copy failed channel_consumer_absent), sends skip it until that
// route's consumer shows life after the failure: a delivery.claim scoped to the route (or its
// endpoint, or unscoped by its app), an inbound message the app published on it, or a live inbox
// subscription on its principal. The proof is the sweep's own row, the revival this daemon's
// memory: a restart forgets revivals, never failures, and a live consumer revives it on its next poll.
import { TightbeamError } from "../protocol/envelope.mjs";
import { CHANNEL_CONSUMER_ABSENT } from "./ops/claims_shared.mjs";

// Same terms as the partial index deliveries_channel_settled (performance_indexes.mjs): one seek.
const LATEST_SETTLED = `SELECT failure_cause, updated_at FROM deliveries
  WHERE channel_route_id = ? AND channel_route_id IS NOT NULL AND (state = 'delivered' OR failure_cause = '${CHANNEL_CONSUMER_ABSENT}')
  ORDER BY updated_at DESC, id DESC LIMIT 1`;

// db -> Map("route:<id>" | "endpoint:<id>" | "app:<id>" -> ISO time last seen alive).
const lastSeen = new WeakMap();

function seenMap(db) {
  let seen = lastSeen.get(db);
  if (!seen) lastSeen.set(db, (seen = new Map()));
  return seen;
}

/**
 * delivery.claim calls this for every claim or empty poll, with its scope: a poll for one route
 * revives that route only, for one endpoint the routes on it, an unscoped poll every route of the
 * app (it drains them all). Returns `now`.
 */
export function noteConsumerClaim(
  db,
  { appId, endpointId, channelRouteId },
  now,
) {
  const key = channelRouteId
    ? `route:${channelRouteId}`
    : endpointId
      ? `endpoint:${endpointId}`
      : `app:${appId}`;
  seenMap(db).set(key, now.toISOString());
  return now;
}

/** An inbound message the route's own app just published on it: its consumer is alive. */
export function noteRouteInbound(db, routeId, now = new Date()) {
  seenMap(db).set(`route:${routeId}`, now.toISOString());
}

/** True when the sweep proved `route` (id, app_id, principal_id, endpoint_id) has no consumer and none has shown life since. */
export function routeConsumerAbsent(context, route, now = new Date()) {
  const latest = context.db.prepare(LATEST_SETTLED).get(route.id);
  if (latest?.failure_cause !== CHANNEL_CONSUMER_ABSENT) return false;
  if (context.eventBus?.hasInboxSubscriber?.(route.principal_id)) return false;
  // A failure stamped in the future (clock step, imported state) cannot be ordered against a poll, so any poll revives.
  const failedAt =
    latest.updated_at <= now.toISOString() ? latest.updated_at : "";
  const seen = seenMap(context.db);
  return ![
    `route:${route.id}`,
    `endpoint:${route.endpoint_id}`,
    `app:${route.app_id}`,
  ].some((key) => seen.get(key) >= failedAt);
}

/**
 * The one rule for a channel copy: none for a route with no consumer, except in a conversation the
 * user wrote on that route. There the answer waits for the app, and the sweep fails it visibly.
 */
export function refusesCopy(context, route, conversationId) {
  return (
    routeConsumerAbsent(context, route) &&
    !context.db
      .prepare(
        "SELECT 1 FROM messages WHERE conversation_id = ? AND origin = 'inbound' AND origin_channel_route_id = ? LIMIT 1",
      )
      .get(conversationId, route.id)
  );
}

/** The routes the insert may write to. A route dropped here was not filtered or refused by its caller. */
export function copyableRoutes(context, routes, { conversationId, messageId }) {
  return routes.filter((route) => {
    if (!refusesCopy(context, route, conversationId)) return true;
    context.logger?.warn?.({
      event: "channel_copy_refused",
      params: { message_id: messageId, channel_route_id: route.id },
      result: { cause: CHANNEL_CONSUMER_ABSENT },
      status: "skipped",
    });
    return false;
  });
}

// An explicit send that refusesCopy fails visibly, naming the live channels; `liveSelectors` may
// throw when none is live.
export function consumerAbsentError(selector, liveSelectors) {
  let live = [];
  try {
    live = liveSelectors();
  } catch (error) {
    if (error?.code !== "no_outbound_channels") throw error;
  }
  return new TightbeamError(
    "channel_unavailable",
    `channel selector "${selector}" has no consumer (its last copy went unread past the sweep bound); live channels: ${live.join(", ") || "none"}`,
    { field: "channel_selectors" },
  );
}
