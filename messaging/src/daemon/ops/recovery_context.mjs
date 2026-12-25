// recovery.context — the replacement session's one read-only recovery
// projection.  It deliberately rebuilds context from current canonical rows:
// no transcript snapshot, route address, credential, or reply capability is
// copied into recovery lineage.

import { TightbeamError } from '../../protocol/envelope.mjs';
import { withTransaction } from '../db.mjs';
import { buildLifecycleView } from './lifecycle_view.mjs';
import { holderNoteVisibleSql, isHolderOnlyKey } from './reserved_notice.mjs';

// The failure_reason of a replacement admitted because the agent's home changed runtime: no failure, no root.
export const RUNTIME_SWITCHED = 'runtime_switched';

// A switch leaves the moved reply waits and bindings sessionless (the new endpoint had no session yet). Adoption gives the
// endpoint its session and generation; stamping them here is what makes the readers match the waits to this session.
export function restampMovedExpectations(db, endpointId) {
  const session = db.prepare('SELECT provider_session_id AS id, process_generation AS generation FROM endpoints WHERE id = ?').get(endpointId);
  db.prepare("UPDATE reply_waits SET provider_session_id = ?, process_generation = ? WHERE endpoint_id = ? AND provider_session_id IS NULL AND state IN ('pending_delivery', 'eligible')").run(session.id, session.generation, endpointId);
  db.prepare("UPDATE reply_bindings SET source_provider_session_id = ?, source_process_generation = ? WHERE target_endpoint_id = ? AND source_provider_session_id IS NULL AND state = 'active'").run(session.id, session.generation, endpointId);
}

function requestFields(payload) {
  if (!payload || typeof payload !== 'object' || Array.isArray(payload)) {
    throw new TightbeamError('malformed_request', 'request is required and must be an object');
  }
  const allowed = new Set(['resume_request_id', 'endpoint_id']);
  for (const field of Object.keys(payload)) {
    if (!allowed.has(field)) throw new TightbeamError('malformed_request', `recovery.context declares "${field}", which is not part of its request contract`, { field });
  }
  for (const field of allowed) {
    if (typeof payload[field] !== 'string' || payload[field].length === 0) {
      throw new TightbeamError('malformed_request', `${field} is required and must be a non-empty string`, { field });
    }
  }
  return payload;
}

function refuse() {
  // Unknown requests, foreign endpoints, and incorrectly linked endpoints
  // all return this identical response.  Recovery must not become a queue
  // or session-existence oracle.
  throw new TightbeamError('permission_denied', 'recovery context is not granted for this replacement');
}

function linkedReplacement(db, appId, { resume_request_id: requestId, endpoint_id: endpointId }) {
  const row = db
    .prepare(
      `SELECT replacement.id AS replacement_request_id,
              replacement.endpoint_id AS replacement_endpoint_id,
              replacement.session_id AS replacement_request_session_id,
              original.id AS original_request_id,
              original.endpoint_id AS original_endpoint_id,
              original.session_id AS original_session_id,
              original.replacement_endpoint_id AS admitted_replacement_endpoint_id,
              original.replacement_session_id AS replacement_session_id,
              original.replacement_failure_reason AS failure_reason,
              original.conversation_id AS conversation_id,
              original.message_id AS message_id,
              original.principal_id AS principal_id
         FROM resume_requests replacement
         JOIN resume_requests original ON original.id = replacement.replacement_for_request_id
         JOIN endpoints replacement_endpoint ON replacement_endpoint.id = replacement.endpoint_id
        WHERE replacement.id = ?
          AND replacement.endpoint_id = ?
          AND replacement.recovery_mode = 'replacement'
          AND replacement.state IN ('pending', 'claimed')
          AND original.recovery_mode = 'exact_resume'
          AND replacement_endpoint.created_by_app_id = ?`,
    )
    .get(requestId, endpointId, appId);
  if (!row || row.admitted_replacement_endpoint_id !== endpointId) refuse();
  return row;
}

// Every recovery render and custody switch depends on this canonical shape.
// Keep validation here, rather than separately relaxing allocation/read paths.
export function validateRecoveryContextState(db, appId, row, { allowUnboundReplacement = false } = {}) {
  // The message's root: the one it opened, else the nearest one its reply chain opened (a second reply in an
  // open thread opens no root of its own, as inbox.list resolves it). Same conversation and app either way.
  const root = db
    .prepare(
      `WITH RECURSIVE lineage(id, in_reply_to_message_id, depth) AS (
         SELECT id, in_reply_to_message_id, 0 FROM messages WHERE id = ?
         UNION ALL
         SELECT m.id, m.in_reply_to_message_id, lineage.depth + 1
           FROM messages m JOIN lineage ON lineage.in_reply_to_message_id = m.id
          WHERE lineage.depth < 1000
       )
       SELECT root.*, lineage.depth AS lineage_depth
         FROM lineage
         JOIN message_effects opening ON opening.message_id = lineage.id AND opening.effect = 'open'
         JOIN obligations root ON root.id = opening.obligation_id
         JOIN principals owner ON owner.id = root.accountable_principal_id
        WHERE root.role = 'root'
          AND root.conversation_id = ?
          AND owner.created_by_app_id = ?
        ORDER BY lineage.depth ASC, root.created_at ASC, root.id ASC
        LIMIT 1`,
    )
    .get(row.message_id, row.conversation_id, appId);
  const incompleteLineage =
    typeof row.original_session_id !== 'string' ||
    (!allowUnboundReplacement && typeof row.replacement_session_id !== 'string') ||
    row.failure_reason !== 'exact_session_unavailable';
  // A root an earlier message opened is this wake's only when it is the woken principal's own work: never another agent's
  // root reached through a reply to it.
  // Nor when the wake carries only the daemon's own cut-off or limit note: that asks for the exact session to continue,
  // so with the session gone the requester is told.
  const foreignAncestor =
    root && root.lineage_depth > 0 &&
    (root.accountable_principal_id !== row.principal_id ||
      isHolderOnlyKey(db.prepare('SELECT idempotency_key AS key FROM messages WHERE id = ?').get(row.message_id)?.key));
  if (!root || foreignAncestor || root.status !== 'open' || !Number.isInteger(root.generation) || root.generation <= 0 || incompleteLineage) {
    // This operation is intentionally read-only.  Admission records an
    // auditable failure when it cannot construct this shape; a later read
    // merely refuses to turn incomplete records into an action prompt.
    throw new TightbeamError('obligation_conflict', 'replacement recovery context is incomplete; re-read operator recovery evidence');
  }
  let subject = null;
  try { subject = JSON.parse(db.prepare('SELECT metadata FROM conversations WHERE id = ?').get(root.conversation_id)?.metadata ?? '{}').subject; } catch { subject = null; }
  const participants = db.prepare('SELECT COUNT(*) AS n FROM conversation_participants WHERE conversation_id = ?').get(root.conversation_id).n;
  const messages = db.prepare('SELECT COUNT(*) AS n FROM messages WHERE conversation_id = ?').get(root.conversation_id).n;
  if (typeof subject !== 'string' || subject.trim().length === 0 || participants === 0 || messages === 0) {
    throw new TightbeamError('obligation_conflict', 'replacement recovery context is incomplete; re-read operator recovery evidence');
  }
  const activeCustody = db.prepare(
    "SELECT 1 FROM obligations WHERE parent_id = ? AND status = 'open' AND custodian_endpoint_id IS NOT NULL LIMIT 1",
  ).get(root.id);
  const attention = db.prepare('SELECT 1 FROM root_attention WHERE root_obligation_id = ? LIMIT 1').get(root.id);
  const brokenWatch = db.prepare(
    `WITH RECURSIVE chain(id) AS (
       SELECT id FROM obligations WHERE id = ?
       UNION ALL SELECT child.id FROM obligations child JOIN chain parent ON child.parent_id = parent.id
     )
     SELECT 1 FROM obligations delegation
      LEFT JOIN handoff_watches watch ON watch.delegation_id = delegation.id
      WHERE delegation.id IN (SELECT id FROM chain) AND delegation.role = 'delegation' AND delegation.status = 'open'
        AND (watch.id IS NULL OR watch.state = 'closed') LIMIT 1`,
  ).get(root.id);
  const badAck = db.prepare(
    `SELECT 1 WHERE (? IS NOT NULL AND (? IS NULL OR ? IS NULL))
       OR (? IS NOT NULL AND NOT EXISTS (SELECT 1 FROM deliveries WHERE id = ?))`,
  ).get(root.ack_accepted_at, root.ack_message_id, root.ack_delivery_id, root.ack_delivery_id, root.ack_delivery_id);
  if ((!activeCustody && !attention) || brokenWatch || badAck) {
    throw new TightbeamError('obligation_conflict', 'replacement recovery context is incomplete; re-read operator recovery evidence');
  }
  return root.id;
}

function conversationSubject(db, conversationId) {
  try {
    return JSON.parse(db.prepare('SELECT metadata FROM conversations WHERE id = ?').get(conversationId)?.metadata ?? '{}').subject || '(no subject)';
  } catch {
    return '(no subject)';
  }
}

function messagesForRecovery(db, conversationId, endpointIds) {
  return db
    .prepare(
      `SELECT id AS message_id, sender_principal_id, body, created_at
         FROM messages
        WHERE conversation_id = ? AND ${holderNoteVisibleSql('messages', endpointIds)}
        ORDER BY created_at ASC, id ASC`,
    )
    .all(conversationId, ...endpointIds);
}

function unreadForRecovery(db, endpointId) {
  return db
    .prepare(
      `SELECT d.message_id AS message_id
         FROM deliveries d
        WHERE d.endpoint_id = ?
          AND d.state != 'failed'
          AND d.read_at IS NULL
          AND d.acknowledged_at IS NULL
        ORDER BY d.created_at ASC, d.id ASC`,
    )
    .all(endpointId);
}

export const recoveryContextOp = {
  name: 'recovery.context',
  allowedScopes: ['agent'],
  permission: 'manage_obligations',
  handler(context, payload, connection) {
    return withTransaction(context.db, () => {
      const request = requestFields(payload);
      const lineage = linkedReplacement(context.db, connection.appId, request);
      // A runtime switch has no failed work to recover, so a thread without a root still gets its conversation.
      const rootless = lineage.failure_reason === RUNTIME_SWITCHED;
      const chain = rootless ? null : buildLifecycleView(context, connection.appId, { root_obligation_id: validateRecoveryContextState(context.db, connection.appId, lineage) }).chains[0];
      if (!rootless && !chain) refuse();
      const subject = rootless ? conversationSubject(context.db, lineage.conversation_id) : chain.subject;
      const participants = context.db
      .prepare(
        `SELECT p.id AS principal_id, p.display_name AS display_name
           FROM conversation_participants cp
           JOIN principals p ON p.id = cp.principal_id
          WHERE cp.conversation_id = ?
          ORDER BY cp.added_at ASC, p.id ASC`,
      )
      .all(lineage.conversation_id)
      .map((row) => ({ principal_id: row.principal_id, display_name: row.display_name ?? null }));
      if (participants.length === 0 || subject === null) {
        throw new TightbeamError('obligation_conflict', 'replacement recovery context is incomplete; re-read operator recovery evidence');
      }
      return {
        result: {
        conversation_id: lineage.conversation_id,
        subject,
        participants,
        messages: messagesForRecovery(context.db, lineage.conversation_id, [lineage.original_endpoint_id, lineage.replacement_endpoint_id]),
        unread: { message_ids: unreadForRecovery(context.db, request.endpoint_id).map((row) => row.message_id) },
        root: chain,
        lineage: {
          original_request_id: lineage.original_request_id,
          original_endpoint_id: lineage.original_endpoint_id,
          original_session_id: lineage.original_session_id,
          replacement_request_id: lineage.replacement_request_id,
          replacement_endpoint_id: lineage.replacement_endpoint_id,
          replacement_session_id: lineage.replacement_session_id,
          failure_reason: lineage.failure_reason,
        },
        },
      };
    });
  },
};
