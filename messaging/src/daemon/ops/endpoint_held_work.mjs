// endpoint.held_work (tldr-27): the open requests a few listed sessions hold, so a caller can tell what each
// is working on. Holding is the daemon's own rule (thread_owed_by): the work rests on the deepest open node
// with a bound custodian (an offer not yet accepted leaves it with the offerer), and that custodian's newest
// replacement (forward resume lineage) holds it. Read-only. At most MAX_ENDPOINTS ids and HELD_WORK_PER_ENDPOINT
// requests each, subjects clipped: the result always fits one frame, whatever endpoint.list returned.

import { TightbeamError } from "../../protocol/envelope.mjs";
import { rootOf } from "../held_request.mjs";
import { conversationSubject } from "./inbox_list.mjs";
import { listedAuthorities } from "./endpoint_list.mjs";
import { chainNodes } from "./lifecycle_view.mjs";
import { predecessorEndpointIds } from "./thread_list.mjs";
import { currentHolder, latestReplacement } from "./thread_owed_by.mjs";

export const MAX_ENDPOINTS = 50;
const HELD_WORK_PER_ENDPOINT = 3;
const SUBJECT_MAX = 200;

function parsePayload(payload) {
  const ids = payload?.endpoint_ids;
  const valid =
    Array.isArray(ids) &&
    ids.length > 0 &&
    ids.length <= MAX_ENDPOINTS &&
    ids.every((id) => typeof id === "string" && id.length > 0);
  if (!valid)
    throw new TightbeamError(
      "malformed_request",
      `endpoint_ids must be an array of 1 to ${MAX_ENDPOINTS} endpoint ids`,
      { field: "endpoint_ids" },
    );
  return [...new Set(ids)];
}

// Only endpoints this application created, under authorities its grant covers (endpoint.list's rule).
function ownedEndpoints(db, connection, ids) {
  const authorities = new Set(
    listedAuthorities(connection.permissions.get("register_endpoints"), null),
  );
  const row = db.prepare(
    "SELECT id, authority_name FROM endpoints WHERE id = ? AND created_by_app_id = ?",
  );
  return ids.filter((id) =>
    authorities.has(row.get(id, connection.appId)?.authority_name),
  );
}

// Open roots touching these sessions or the sessions they replaced: candidates, judged by currentHolder below.
function candidateRoots(db, appId, endpointIds) {
  const custodians = [
    ...new Set(
      endpointIds.flatMap((id) => [
        id,
        ...predecessorEndpointIds(db, appId, id),
      ]),
    ),
  ];
  const nodes = db
    .prepare(
      `SELECT * FROM obligations
        WHERE role IN ('attempt', 'delegation') AND status = 'open'
          AND custodian_endpoint_id IN (SELECT value FROM json_each(?))`,
    )
    .all(JSON.stringify(custodians));
  const roots = new Map();
  for (const node of nodes) {
    const root = rootOf(db, node);
    if (root?.status === "open") roots.set(root.id, root);
  }
  return [...roots.values()];
}

function holderOf(db, appId, root) {
  const node = currentHolder(chainNodes(db, root.id));
  return node
    ? {
        endpointId: latestReplacement(db, appId, node.custodian_endpoint_id),
        updatedAt: node.updated_at,
      }
    : null;
}

function entryFor(db, root, updatedAt) {
  const metadata = db
    .prepare("SELECT metadata FROM conversations WHERE id = ?")
    .get(root.conversation_id)?.metadata;
  const subject = conversationSubject(metadata);
  return {
    work_id: root.id,
    subject: subject === null ? null : subject.slice(0, SUBJECT_MAX),
    updated_at: updatedAt,
  };
}

/** endpoint id -> { held_work (newest first, up to 3), held_work_count } for each owned endpoint asked about. */
export function heldWorkFor(db, appId, endpointIds) {
  const held = new Map(
    endpointIds.map((id) => [id, { held_work: [], held_work_count: 0 }]),
  );
  const owned = [];
  for (const root of candidateRoots(db, appId, endpointIds)) {
    const holder = holderOf(db, appId, root);
    if (holder && held.has(holder.endpointId)) owned.push({ ...holder, root });
  }
  owned.sort(
    (a, b) =>
      b.updatedAt.localeCompare(a.updatedAt) ||
      b.root.id.localeCompare(a.root.id),
  );
  for (const { endpointId, updatedAt, root } of owned) {
    const target = held.get(endpointId);
    target.held_work_count += 1;
    if (target.held_work.length < HELD_WORK_PER_ENDPOINT)
      target.held_work.push(entryFor(db, root, updatedAt));
  }
  return held;
}

export const endpointHeldWorkOp = {
  name: "endpoint.held_work",
  allowedScopes: ["agent"],
  permission: "register_endpoints",
  handler(context, payload, connection) {
    const started = performance.now();
    const ids = parsePayload(payload);
    const held = heldWorkFor(
      context.db,
      connection.appId,
      ownedEndpoints(context.db, connection, ids),
    );
    context.logger?.info({
      event: "endpoint.held_work",
      params: { asked: ids.length },
      result: {
        owned: held.size,
        holding: [...held.values()].filter((row) => row.held_work_count > 0)
          .length,
      },
      status: "ok",
      latency_ms: Math.round(performance.now() - started),
    });
    return { result: { held_work: Object.fromEntries(held) } };
  },
};
