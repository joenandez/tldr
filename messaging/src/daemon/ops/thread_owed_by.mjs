// The agent that owes a thread's caller (plan §2.4 `send --thread` step 1), split out of thread.history.
// When the caller's own work is closed and an operator superseded it (acad-48 T3), the debt follows the
// supersede chain to the open work that replaced it, and `owed_by` names that work's holder and thread.

import { chainNodes } from "./lifecycle_view.mjs";
import { openSuccessorRoot } from "../supersession.mjs";

// The node the work currently rests on: the deepest open node with a bound
// custodian. An offer not yet accepted leaves the work with the offerer.
export function currentHolder(nodes) {
  const held = nodes.filter(
    (node) => node.status === "open" && node.custodian_endpoint_id !== null,
  );
  return (
    held.find((node) => !held.some((child) => child.parent_id === node.id)) ??
    null
  );
}

// The newest root the caller set opened here, preferring open work.
function callerRoot(db, conversationId, endpointIds) {
  const marks = endpointIds.map(() => "?").join(", ");
  return (
    db
      .prepare(
        `SELECT o.id, o.status, o.resolution, replacement.resolution AS superseded_by_resolution
         FROM obligations o JOIN message_effects me ON me.obligation_id = o.id AND me.effect = 'open'
         LEFT JOIN obligations replacement ON replacement.id = o.resolution_replacement_id
        WHERE o.conversation_id = ? AND o.role = 'root'
          AND json_extract(me.effect_payload, '$.declaration.sender_endpoint_id') IN (${marks})
        ORDER BY o.status = 'open' DESC, o.created_at DESC, o.id DESC
        LIMIT 1`,
      )
      .get(conversationId, ...endpointIds) ?? null
  );
}

// Forward resume lineage: the newest session that took over `endpointId`,
// transitively. The visited set stops a malformed cycle.
export function latestReplacement(db, appId, endpointId) {
  const next = db.prepare(
    `SELECT rr.replacement_endpoint_id AS id
       FROM resume_requests rr JOIN endpoints e ON e.id = rr.replacement_endpoint_id AND e.created_by_app_id = ?
      WHERE rr.endpoint_id = ? AND rr.replacement_endpoint_id IS NOT NULL
      ORDER BY COALESCE(rr.replacement_admitted_at, rr.updated_at) DESC, rr.id DESC
      LIMIT 1`,
  );
  const visited = new Set([endpointId]);
  let current = endpointId;
  for (
    let row = next.get(appId, current);
    row && !visited.has(row.id);
    row = next.get(appId, current)
  ) {
    visited.add(row.id);
    current = row.id;
  }
  return current;
}

// What is owed on one root: its attempt's custodian (through resume lineage), plus how the root stands.
function ownedRoot({ db, appId, root, session }) {
  const nodes = chainNodes(db, root.id);
  const attempts = nodes.filter(
    (node) => node.role === "attempt" && node.parent_id === root.id,
  );
  const attempt =
    attempts.find((node) => node.status === "open") ?? attempts.at(-1);
  if (!attempt) return null;
  const endpointId = latestReplacement(
    db,
    appId,
    attempt.custodian_endpoint_id,
  );
  const holderNode = currentHolder(nodes);
  return {
    ...session(endpointId),
    root_obligation_id: root.id,
    root_status: root.status,
    // How the caller's own root ended (null while open); a follow-up refusal labels it from here, never from the thread's chosen root.
    root_resolution: root.resolution ?? null,
    // A superseded root ended however the node that superseded it ended.
    root_superseded_by_resolution:
      root.resolution === "superseded"
        ? (root.superseded_by_resolution ?? null)
        : null,
    replaced_endpoint_id:
      endpointId === attempt.custodian_endpoint_id
        ? null
        : attempt.custodian_endpoint_id,
    delegated_to:
      holderNode?.role === "delegation"
        ? session(holderNode.custodian_endpoint_id)
        : null,
  };
}

// The agent that owes the caller (plan §2.4 send --thread step 1): the
// custodian of the caller's root attempt. Delegating does not move the debt
// (the delegate is reported as information); a replacement inherits it.
// Null when the caller opened no work here. A closed root with an open successor
// (supersede chain) is owed by the successor's holder, on the successor's thread.
export function owedBy(db, appId, { conversationId, caller, session }) {
  const own = callerRoot(db, conversationId, caller.endpointIds);
  if (!own) return null;
  const successor =
    own.status === "open" ? null : openSuccessorRoot(db, appId, own.id);
  const forwarded =
    successor && ownedRoot({ db, appId, root: successor, session });
  if (!forwarded) return ownedRoot({ db, appId, root: own, session });
  return {
    ...forwarded,
    conversation_id: successor.conversation_id,
    superseded_root_id: own.id,
  };
}
