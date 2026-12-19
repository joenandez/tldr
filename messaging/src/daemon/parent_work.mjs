// Parent work (acad-48 T1/T2): `agent request --parent-work <work>` names the work the requester holds
// that the new work is part of. The daemon accepts it only from the session holding that work (its open
// attempt, or an open accepted delegation under it, through resume lineage), records it in the open
// effect's declaration, and reads it back (`parentWorkOf`). tldr knows nothing of Academy here.
//
// Additive: no table, no column. The parent rides the open effect's declaration, as the requester does.

import { TightbeamError } from "../protocol/envelope.mjs";
import { commitIdempotencyKey } from "./action_id_replay.mjs";
import { rootOf } from "./held_request.mjs";
import { openChildWork } from "./child_work.mjs";
import { predecessorEndpointIds } from "./ops/thread_list.mjs";
import { resolveSendBranch, requirePrincipal } from "./ops/message_shared.mjs";

/** The parent work a root was opened under, or null. */
export function parentWorkOf(db, rootId) {
  const row = db
    .prepare(
      "SELECT json_extract(effect_payload, '$.declaration.parent_work_id') AS parent FROM message_effects WHERE effect = 'open' AND obligation_id = ?",
    )
    .get(rootId);
  return typeof row?.parent === "string" ? row.parent : null;
}

/** `{ open_child_work_ids }` for an open root with open --parent-work children; nothing otherwise (additive). */
export function openChildWorkField(db, root) {
  const ids = root.status === "open" ? openChildWork(db, root.id) : [];
  return ids.length === 0 ? {} : { open_child_work_ids: ids };
}

/** `{ parent_work_id }` for a chain projection that has a parent; nothing otherwise, so old readers see no new field. */
export function parentWorkField(db, rootId) {
  const parent = parentWorkOf(db, rootId);
  return parent === null ? {} : { parent_work_id: parent };
}

/**
 * The open roots an endpoint holds (its open attempt, or an open accepted delegation under the root),
 * counting the sessions it replaced. Map of root id -> that root's parent work id (or null).
 */
export function heldOpenRoots(db, appId, endpointId) {
  const ids = [endpointId, ...predecessorEndpointIds(db, appId, endpointId)];
  const nodes = db
    .prepare(
      `SELECT * FROM obligations WHERE status = 'open' AND role IN ('attempt', 'delegation') AND custodian_endpoint_id IN (${ids.map(() => "?").join(", ")})`,
    )
    .all(...ids);
  const roots = new Map();
  for (const node of nodes) {
    const root = rootOf(db, node);
    if (root?.status === "open" && !roots.has(root.id))
      roots.set(root.id, parentWorkOf(db, root.id));
  }
  return roots;
}

/** Whether the daemon already committed this request (a retry): it then replays, whatever the parent's state is now. */
function alreadyCommitted(db, { connection, request, declared }) {
  const key = commitIdempotencyKey(db, {
    appId: connection.appId,
    request,
    effect: declared,
    senderPrincipalId: request.sender_principal_id,
  });
  return (
    typeof key === "string" &&
    Boolean(
      db
        .prepare(
          "SELECT 1 FROM messages WHERE app_id = ? AND idempotency_key = ?",
        )
        .get(connection.appId, key),
    )
  );
}

/** Whether the declared sender is this application's endpoint of the sending principal, and holds the parent work. */
function senderHolds(db, { connection, request, declared }) {
  const endpoint = db
    .prepare(
      "SELECT principal_id, created_by_app_id FROM endpoints WHERE id = ?",
    )
    .get(declared.sender_endpoint_id);
  if (
    endpoint?.created_by_app_id !== connection.appId ||
    endpoint.principal_id !== request.sender_principal_id
  )
    return "sender_endpoint";
  const held = heldOpenRoots(db, connection.appId, declared.sender_endpoint_id);
  return held.has(declared.parent_work_id) ? "allowed" : "not_held";
}

// "allowed", "replay", or the reason the sender may not name this parent.
function verdict({ context, connection, request }) {
  const { db } = context;
  const declared = request.obligation_effect;
  const sender = requirePrincipal(
    db,
    request.sender_principal_id,
    "sender_principal_id",
  );
  const unfit =
    resolveSendBranch(connection, sender) !== "agent"
      ? "not_an_agent_sender"
      : [declared.parent_work_id, declared.sender_endpoint_id].some(
          (field) => typeof field !== "string",
        ) && "malformed";
  if (unfit) return unfit;
  if (alreadyCommitted(db, { connection, request, declared })) return "replay";
  return senderHolds(db, { connection, request, declared });
}

/**
 * message.commit's parent-work gate, run before the commit writes anything. A request that does not
 * name a parent is untouched; one the daemon already committed (a retry) replays whatever the parent's
 * state now is.
 */
export function requireParentWorkHolder(context, connection, request) {
  const declared = request?.obligation_effect;
  if (declared?.type !== "open" || declared.parent_work_id === undefined)
    return;
  const params = {
    parent_work_id: declared.parent_work_id,
    sender_endpoint_id: declared.sender_endpoint_id ?? null,
  };
  const reason = verdict({ context, connection, request });
  const allowed = reason === "allowed" || reason === "replay";
  context.logger?.[allowed ? "info" : "warn"]?.({
    event: "parent_work.check",
    params,
    result: { reason },
    status: allowed ? "allowed" : "refused",
  });
  if (allowed) return;
  // One answer for unknown, foreign, closed and not-held work: it never says which.
  throw new TightbeamError(
    "not_work_holder",
    "only the session holding that work (or its resume lineage) may name it as a parent",
    { field: "obligation_effect.parent_work_id" },
  );
}
