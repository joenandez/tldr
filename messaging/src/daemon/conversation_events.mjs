// Per-conversation append-only event stream (conversation.events.v1, tldr-21). Schema 34.
// `seq` comes from a counter row (conversation_event_heads), never MAX(seq): compacting deltas
// leaves holes in replay but never frees a number. `message_key` is storage only (set on
// message_delta rows) so message-landing compaction is an indexed delete; `append_id` is the writer's retry
// key and `writer_endpoint_id` whose it is (null: the operator). None of them is in the envelope.

import { isDeepStrictEqual } from "node:util";

import { TightbeamError } from "../protocol/envelope.mjs";

/** Schema 34: `conversation_events` and its seq counter. Additive; no existing row changes. */
export function applyConversationEventsMigration(db) {
  db.exec(`
    CREATE TABLE conversation_event_heads (
      conversation_id TEXT PRIMARY KEY REFERENCES conversations(id),
      last_seq INTEGER NOT NULL
    );
    CREATE TABLE conversation_events (
      conversation_id TEXT NOT NULL REFERENCES conversations(id),
      seq INTEGER NOT NULL,
      session_id TEXT,
      runtime TEXT,
      ts TEXT NOT NULL,
      type TEXT NOT NULL,
      payload TEXT NOT NULL,
      message_key TEXT,
      append_id TEXT,
      writer_endpoint_id TEXT,
      PRIMARY KEY (conversation_id, seq)
    );
    CREATE INDEX conversation_events_message_key ON conversation_events(conversation_id, message_key) WHERE message_key IS NOT NULL;
    CREATE UNIQUE INDEX conversation_events_append_id ON conversation_events(conversation_id, append_id) WHERE append_id IS NOT NULL`);
}

/** The message key a delta carries, or null for any other event. */
export const deltaKey = (type, payload) =>
  type === "message_delta" ? payload.message_key : null;

/** True when a message of this conversation already carries `messageKey`: its deltas are history. */
export function messageLanded(db, conversationId, messageKey) {
  return Boolean(
    db
      .prepare(
        "SELECT 1 FROM messages WHERE conversation_id = ? AND json_valid(metadata) AND json_type(metadata, '$.message_key') = 'text' AND json_extract(metadata, '$.message_key') = ? LIMIT 1",
      )
      .get(conversationId, messageKey),
  );
}

// What an envelope may add around its payload (ids, timestamp, the endpoint's own session id and runtime). A bound
// on the whole envelope keeps every stored event deliverable: it always fits a replay page and a push frame.
export const ENVELOPE_OVERHEAD_MAX_BYTES = 4096;

function requireDeliverable(envelope) {
  const overhead =
    Buffer.byteLength(JSON.stringify(envelope), "utf8") -
    Buffer.byteLength(JSON.stringify(envelope.payload), "utf8");
  if (overhead > ENVELOPE_OVERHEAD_MAX_BYTES)
    throw new TightbeamError(
      "malformed_request",
      "the session id and runtime of this endpoint are too long for an event envelope",
      { field: "endpoint_id", reason: "envelope_too_large" },
    );
}

/**
 * The event `appendId` already stored, or null. The same writer repeating the same event after a lost ack gets
 * it back; the id on any other event is a collision.
 */
export function appendedEvent(
  db,
  { conversationId, session, type, payload, appendId },
) {
  if (appendId === null) return null;
  const row = db
    .prepare(
      "SELECT seq, session_id, runtime, ts, type, payload, writer_endpoint_id FROM conversation_events WHERE conversation_id = ? AND append_id = ?",
    )
    .get(conversationId, appendId);
  if (!row) return null;
  if (
    row.type !== type ||
    row.writer_endpoint_id !== (session?.id ?? null) ||
    !isDeepStrictEqual(JSON.parse(row.payload), payload)
  )
    throw new TightbeamError(
      "idempotency_collision",
      "append_id was already used for a different event",
      { field: "append_id" },
    );
  return envelopeOf(conversationId, row);
}

/**
 * Stores one event at the conversation's next seq. The caller holds the transaction: the counter row and
 * the event row commit together. Returns the envelope.
 */
export function insertEvent(
  db,
  { conversationId, session, type, payload, appendId },
) {
  const { last_seq: seq } = db
    .prepare(
      `INSERT INTO conversation_event_heads (conversation_id, last_seq) VALUES (?, 1)
       ON CONFLICT(conversation_id) DO UPDATE SET last_seq = last_seq + 1 RETURNING last_seq`,
    )
    .get(conversationId);
  const envelope = {
    conversation_id: conversationId,
    seq,
    session_id: session?.sessionId ?? null,
    runtime: session?.runtime ?? null,
    ts: new Date().toISOString(),
    type,
    payload,
  };
  requireDeliverable(envelope);
  db.prepare(
    "INSERT INTO conversation_events (conversation_id, seq, session_id, runtime, ts, type, payload, message_key, append_id, writer_endpoint_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
  ).run(
    conversationId,
    seq,
    envelope.session_id,
    envelope.runtime,
    envelope.ts,
    type,
    JSON.stringify(payload),
    deltaKey(type, payload),
    appendId,
    session?.id ?? null,
  );
  return envelope;
}

/** The conversation's last assigned seq, 0 when it has none. */
export function headSeq(db, conversationId) {
  return (
    db
      .prepare(
        "SELECT last_seq FROM conversation_event_heads WHERE conversation_id = ?",
      )
      .get(conversationId)?.last_seq ?? 0
  );
}

export const REPLAY_MAX_BYTES = 512 * 1024;

const envelopeOf = (conversationId, row) => ({
  conversation_id: conversationId,
  seq: row.seq,
  session_id: row.session_id,
  runtime: row.runtime,
  ts: row.ts,
  type: row.type,
  payload: JSON.parse(row.payload),
});

/** Stored events with seq > afterSeq, oldest first, up to REPLAY_MAX_BYTES serialized; `more` when the bound cut it. */
export function replayEvents(db, conversationId, afterSeq) {
  const rows = db
    .prepare(
      "SELECT seq, session_id, runtime, ts, type, payload FROM conversation_events WHERE conversation_id = ? AND seq > ? ORDER BY seq",
    )
    .iterate(conversationId, afterSeq);
  const events = [];
  let bytes = 2; // the array's brackets; each event adds its own bytes and a comma
  for (const row of rows) {
    const event = envelopeOf(conversationId, row);
    bytes += Buffer.byteLength(JSON.stringify(event), "utf8") + 1;
    if (events.length > 0 && bytes > REPLAY_MAX_BYTES)
      return { events, more: true };
    events.push(event);
  }
  return { events, more: false };
}

/**
 * A message with `metadata.message_key` replaces that key's deltas: delete them, in the caller's
 * transaction (insertMessage). Turn events and other keys stay; the head seq never moves back.
 */
export function compactDeltas(db, conversationId, metadata) {
  const key = metadata?.message_key;
  // No delta has an ill-formed key, and SQLite would bind one as a different, valid key.
  if (typeof key !== "string" || !key.isWellFormed()) return;
  db.prepare(
    "DELETE FROM conversation_events WHERE conversation_id = ? AND message_key = ?",
  ).run(conversationId, key);
}

/**
 * The same for message rows written without insertMessage (state.import). Their metadata is stored text that may
 * not be JSON, so the key is read, and matched, inside SQLite by the rule messageLanded uses: a key never passes
 * through JavaScript, where an ill-formed one would decode into a different, valid key.
 */
export function compactImportedDeltas(db, messageRows = []) {
  const remove = db.prepare(
    `DELETE FROM conversation_events WHERE conversation_id = ?1 AND message_key =
       (SELECT CASE WHEN json_valid(?2) AND json_type(?2, '$.message_key') = 'text' THEN json_extract(?2, '$.message_key') END)`,
  );
  for (const { conversation_id: conversationId, metadata } of messageRows)
    if (typeof metadata === "string") remove.run(conversationId, metadata);
}
