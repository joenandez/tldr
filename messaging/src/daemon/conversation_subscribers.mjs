// Live conversation.events subscribers: one record per (connection, conversation), in memory only
// (connection-scoped like endpoint.subscribe). A record is { connection, appId, conversationId, tuple, lastSeq }.

export function createConversationRegistry() {
  const byConversation = new Map(); // conversation id -> Map(connection -> record)
  const registry = {
    add(record) {
      const byConnection =
        byConversation.get(record.conversationId) ?? new Map();
      byConnection.set(record.connection, record);
      byConversation.set(record.conversationId, byConnection);
    },

    remove(connection, conversationId) {
      const byConnection = byConversation.get(conversationId);
      byConnection?.delete(connection);
      if (byConnection?.size === 0) byConversation.delete(conversationId);
    },

    list(conversationId) {
      return [...(byConversation.get(conversationId)?.values() ?? [])];
    },

    /** Removes `record` only if it is still the registered one (a resubscribe may have replaced it). */
    drop(record) {
      if (
        byConversation.get(record.conversationId)?.get(record.connection) ===
        record
      )
        registry.remove(record.connection, record.conversationId);
    },

    removeConnection(connection) {
      for (const conversationId of [...byConversation.keys()])
        registry.remove(connection, conversationId);
    },
  };
  return registry;
}
