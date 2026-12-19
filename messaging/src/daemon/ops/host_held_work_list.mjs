// host.held_work.list — session_hosts.held_work.v1, docs/protocol.md
// «host.held_work.list». A host reads, for the sessions it displays, the work
// each one holds: the conversation subject and the newest message on it.
// Scope is exactly host.message.lookup's: endpoints bound to the host, the
// sessions it names by (authority_name, provider_session_id), and their resume
// lineage (authorizedEndpointIds). Strictly read-only: two SELECTs (scope, then
// held work), no transaction, no write; a change between them only shifts the list.

import { TightbeamError } from "../../protocol/envelope.mjs";
import {
  authorizedEndpointIds,
  validatedSessions,
} from "./host_message_lookup.mjs";
import { conversationSubject } from "./inbox_list.mjs";

const FIELDS = new Set(["sessions", "limit"]);
const DEFAULT_LIMIT = 200;
const BODY_CAP = 2000;
// Encoded-row budget, under MAX_FRAME_BYTES (1 MiB) with room for the envelope.
const ENCODED_BUDGET = 768 * 1024;

function parsePayload(payload) {
  if (payload === undefined || payload === null) payload = {};
  if (typeof payload !== "object" || Array.isArray(payload)) {
    throw new TightbeamError(
      "malformed_request",
      "host.held_work.list payload must be an object",
      { field: "payload" },
    );
  }
  const unknown = Object.keys(payload).find((key) => !FIELDS.has(key));
  if (unknown)
    throw new TightbeamError(
      "malformed_request",
      `host.held_work.list does not accept ${unknown}`,
      { field: unknown },
    );
  const limit = payload.limit ?? DEFAULT_LIMIT;
  if (!Number.isInteger(limit) || limit < 1 || limit > DEFAULT_LIMIT) {
    throw new TightbeamError(
      "malformed_request",
      `limit must be an integer from 1 to ${DEFAULT_LIMIT}`,
      { field: "limit" },
    );
  }
  return { sessions: validatedSessions(payload), limit };
}

// Open attempts held by the authorized endpoints, newest update first. The
// latest message is the newest on the conversation, any message: a seek on
// messages_conversation_origin(conversation_id, ...) per open attempt.
const HELD_WORK = `
  SELECT o.id AS obligation_id, c.metadata AS conversation_metadata, e.id AS endpoint_id, e.authority_name, e.provider_session_id,
         m.id AS message_id, substr(m.body, 1, ${BODY_CAP}) AS body, m.created_at AS message_created_at,
         COALESCE(m.created_at, o.updated_at) AS updated_at
    FROM obligations o
    JOIN endpoints e ON e.id = o.custodian_endpoint_id
    JOIN conversations c ON c.id = o.conversation_id
    LEFT JOIN messages m ON m.id = (SELECT id FROM messages WHERE conversation_id = o.conversation_id ORDER BY created_at DESC, id DESC LIMIT 1)
   WHERE o.role = 'attempt' AND o.status = 'open'
     AND o.custodian_endpoint_id IN (SELECT value FROM json_each(?))
   ORDER BY updated_at DESC, o.id DESC`;

const encodedSize = (row) => Buffer.byteLength(JSON.stringify(row), "utf8");

function projection(row, subject) {
  return {
    authority_name: row.authority_name,
    provider_session_id: row.provider_session_id ?? null,
    endpoint_id: row.endpoint_id,
    obligation_id: row.obligation_id,
    subject,
    latest_update:
      row.message_id === null
        ? null
        : {
            message_id: row.message_id,
            body: row.body ?? "",
            created_at: row.message_created_at,
          },
    updated_at: row.updated_at,
  };
}

function collect(db, authorized, limit) {
  const held_work = [];
  let used = 0;
  for (const row of db
    .prepare(HELD_WORK)
    .iterate(JSON.stringify([...authorized]))) {
    // A blank subject is no display text: the sidecar skips it, so it never counts toward the limit.
    const subject = conversationSubject(row.conversation_metadata);
    if (subject === null) continue;
    const entry = projection(row, subject);
    const size = encodedSize(entry);
    // The first row always goes out, so a repeat request progresses.
    if (
      held_work.length >= limit ||
      (held_work.length > 0 && used + size > ENCODED_BUDGET)
    )
      return { held_work, truncated: true };
    held_work.push(entry);
    used += size;
  }
  return { held_work, truncated: false };
}

export const hostHeldWorkListOp = {
  name: "host.held_work.list",
  allowedScopes: ["agent"],
  permission: "host_sessions",
  handler(context, payload, connection) {
    const { sessions, limit } = parsePayload(payload);
    const hostName =
      context.db
        .prepare("SELECT name FROM applications WHERE id = ?")
        .get(connection.appId)?.name ?? null;
    const authorized = authorizedEndpointIds(context.db, hostName, sessions);
    const result =
      authorized.size === 0
        ? { held_work: [], truncated: false }
        : collect(context.db, authorized, limit);

    context.logger?.info({
      event: "host.held_work_list",
      params: {
        host_name: hostName,
        sessions: sessions.length,
        authorized: authorized.size,
        limit,
      },
      result: { rows: result.held_work.length, truncated: result.truncated },
      status: "ok",
    });
    return { result };
  },
};
