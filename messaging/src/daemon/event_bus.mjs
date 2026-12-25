// In-memory, best-effort live-notification subscriber registry
// (docs/protocol.md "Live notification and event frames" — a protocol
// amendment this repository originates; see the internal provenance record). Deliberately
// not persisted: a subscription is connection-scoped and is lost on
// disconnect or daemon restart by design, matching the documented
// "events are best-effort, the durable inbox is the sole authority"
// contract (adapted from Helm's inbox.mjs degradable-pump pattern,
// the behavior inventory §3).

import { listedAuthorities } from './ops/endpoint_list.mjs';
import { createConversationRegistry } from './conversation_subscribers.mjs';

const sameList = (a, b) => a.length === b.length && a.every((name, i) => name === b[i]);

// null drops the subscriber; the record's own array means unchanged.
function nextAuthorities(record, grant) {
  if (!grant) return null;
  const authorities = listedAuthorities(grant, record.authorityName ?? null);
  return sameList(authorities, record.authorities) ? record.authorities : authorities;
}

function logGrantChange(logger, { appId, reason, authorities }) {
  logger?.info?.({
    event: 'endpoint_subscriber_grant_changed',
    app_id: appId,
    params: { reason, dropped: authorities === null, authority_count: authorities?.length ?? 0 },
  });
}

export function createEventBus() {
  const subscribersByPrincipal = new Map();
  // listener.v1 is intentionally a different registry from inbox.subscribe:
  // it proves only that one fenced listener is attached to one connection.
  const listenerConnections = new Map();
  const disconnectedListeners = new Map();
  // Session hosts (session_hosts.v1): one live connection set per host app id.
  const hostConnectionsByApp = new Map();

  // Endpoint subscribers (endpoint.subscribe): one record per connection.
  const endpointRecords = new Map();

  // Conversation subscribers (conversation.events.subscribe).
  const conversations = createConversationRegistry();

  const listenerKey = (listenerId, listenerGeneration) => `${listenerId}\u0000${listenerGeneration}`;

  return {
    subscribe(principalId, connection) {
      let subscribers = subscribersByPrincipal.get(principalId);
      if (!subscribers) {
        subscribers = new Set();
        subscribersByPrincipal.set(principalId, subscribers);
      }
      subscribers.add(connection);
    },

    subscribeHost(appId, connection) {
      let connections = hostConnectionsByApp.get(appId);
      if (!connections) {
        connections = new Set();
        hostConnectionsByApp.set(appId, connections);
      }
      connections.add(connection);
    },

    /** Drops every host connection of `appId` (its credential was replaced). */
    unsubscribeHost(appId) {
      hostConnectionsByApp.delete(appId);
    },

    hasInboxSubscriber(principalId) {
      return (subscribersByPrincipal.get(principalId)?.size ?? 0) > 0;
    },

    hasHost(appId) {
      return (hostConnectionsByApp.get(appId)?.size ?? 0) > 0;
    },

    /** Pushes to every connection subscribed as host `appId`; returns the delivered count. */
    publishHost(appId, eventName, payload, logger) {
      let delivered = 0;
      for (const connection of hostConnectionsByApp.get(appId) ?? []) {
        try {
          connection.pushEvent(eventName, payload);
          delivered += 1;
        } catch (err) {
          logger?.warn?.({ event: 'host_event_push_failed', app_id: appId, event_name: eventName, message: err.message });
        }
      }
      return delivered;
    },

    subscribeEndpoints(record) {
      record.lastSent ??= new Map();
      endpointRecords.set(record.connection, record);
    },

    hasEndpointSubscribers() {
      return endpointRecords.size > 0;
    },

    endpointSubscribers() {
      return [...endpointRecords.values()];
    },

    /**
     * Re-applies `appId`'s current register_endpoints grant to its endpoint
     * subscribers so a push never shows more than endpoint.list would; a null
     * grant (removed, or the credential was replaced) drops them.
     */
    refreshEndpointSubscribersForApp(appId, { grant, logger, reason }) {
      for (const [connection, record] of endpointRecords) {
        if (record.appId !== appId) continue;
        const authorities = nextAuthorities(record, grant);
        if (authorities === record.authorities) continue;
        if (authorities) record.authorities = authorities;
        else endpointRecords.delete(connection);
        logGrantChange(logger, { appId, reason, authorities });
      }
    },

    dropEndpointSubscriber(record) {
      if (endpointRecords.get(record.connection) === record) endpointRecords.delete(record.connection);
    },

    subscribeConversation: (record) => conversations.add(record),
    unsubscribeConversation: (connection, conversationId) => conversations.remove(connection, conversationId),
    conversationSubscribers: (conversationId) => conversations.list(conversationId),
    dropConversationSubscriber: (record) => conversations.drop(record),

    unsubscribeConnection(connection, logger) {
      conversations.removeConnection(connection);
      const endpointRecord = endpointRecords.get(connection);
      if (endpointRecord) {
        endpointRecords.delete(connection);
        logger?.info?.({ event: 'endpoint_unsubscribe', app_id: endpointRecord.appId });
      }
      for (const subscribers of subscribersByPrincipal.values()) subscribers.delete(connection);
      for (const connections of hostConnectionsByApp.values()) connections.delete(connection);
      for (const [key, attached] of listenerConnections) {
        if (attached === connection) {
          listenerConnections.delete(key);
          const [listenerId, listenerGeneration] = key.split('\u0000');
          disconnectedListeners.set(key, { listenerId, listenerGeneration: Number(listenerGeneration) });
        }
      }
    },

    /**
     * Pushes eventName/payload to every connection currently subscribed
     * to principalId. A single connection's push failure is logged and
     * swallowed — never thrown back to the caller, which is always a
     * post-commit fan-out step for a durable write that has already
     * succeeded.
     */
    publish(principalId, eventName, payload, logger) {
      const subscribers = subscribersByPrincipal.get(principalId);
      if (!subscribers || subscribers.size === 0) return 0;
      let delivered = 0;
      for (const connection of subscribers) {
        try {
          connection.pushEvent(eventName, payload);
          delivered += 1;
        } catch (err) {
          logger?.warn?.({ event: 'event_push_failed', principal_id: principalId, event_name: eventName, message: err.message });
        }
      }
      return delivered;
    },

    attachListener(listenerId, listenerGeneration, connection) {
      const key = listenerKey(listenerId, listenerGeneration);
      const current = listenerConnections.get(key);
      if (current && current !== connection) return false;
      listenerConnections.set(key, connection);
      return true;
    },

    canAttachListener(listenerId, listenerGeneration, connection) {
      const current = listenerConnections.get(listenerKey(listenerId, listenerGeneration));
      return !current || current === connection;
    },

    hasListener(listenerId, listenerGeneration, connection) {
      return listenerConnections.get(listenerKey(listenerId, listenerGeneration)) === connection;
    },

    takeDisconnectedListeners() {
      const listeners = [...disconnectedListeners.values()];
      disconnectedListeners.clear();
      return listeners;
    },

    publishListener(listenerId, listenerGeneration, eventName, payload, logger) {
      const connection = listenerConnections.get(listenerKey(listenerId, listenerGeneration));
      if (!connection) return 0;
      try {
        connection.pushEvent(eventName, payload);
        return 1;
      } catch (err) {
        logger?.warn?.({ event: 'listener_event_push_failed', event_name: eventName, message: err.message });
        return 0;
      }
    },
  };
}
