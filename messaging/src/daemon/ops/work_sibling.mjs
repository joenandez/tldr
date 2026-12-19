// work.sibling_check (acad-48 T2): the caller-scoped, read-only answer to "is this session a sibling of
// mine?", which the CLI asks before it refuses a message to a session in an Academy home that shares no
// thread. Siblings hold open work under one parent work (parent_work.mjs). Identity and gate are
// thread.list's: the caller passes its loaded session tuple, the daemon validates it, and the target is
// any endpoint of this application. Never writes a row.

import { TightbeamError } from "../../protocol/envelope.mjs";
import { heldOpenRoots } from "../parent_work.mjs";
import { validatedEndpoint } from "./thread_list.mjs";

const FIELDS = [
  "principal_id",
  "endpoint_id",
  "process_generation",
  "target_endpoint_id",
];

function parsePayload(payload) {
  if (!payload || typeof payload !== "object" || Array.isArray(payload)) {
    throw new TightbeamError(
      "malformed_request",
      "work.sibling_check payload must be an object",
      { field: "payload" },
    );
  }
  const unknown = Object.keys(payload).find((key) => !FIELDS.includes(key));
  if (unknown)
    throw new TightbeamError(
      "malformed_request",
      `work.sibling_check does not accept ${unknown}`,
      { field: unknown },
    );
  for (const field of ["principal_id", "endpoint_id", "target_endpoint_id"]) {
    if (typeof payload[field] !== "string" || payload[field].length === 0) {
      throw new TightbeamError(
        "malformed_request",
        `${field} is required and must be a non-empty string`,
        { field },
      );
    }
  }
  if (
    !Number.isInteger(payload.process_generation) ||
    payload.process_generation < 1
  ) {
    throw new TightbeamError(
      "malformed_request",
      "process_generation is required and must be a positive integer",
      { field: "process_generation" },
    );
  }
  return payload;
}

/**
 * Whether two sessions are siblings: each holds open work under the same parent work, or the target holds
 * work whose parent is work the caller holds. `parent_work_id` names the shared parent.
 */
export function siblingOf(db, appId, { callerEndpointId, targetEndpointId }) {
  const target = db
    .prepare("SELECT created_by_app_id FROM endpoints WHERE id = ?")
    .get(targetEndpointId);
  if (target?.created_by_app_id !== appId)
    return { sibling: false, parent_work_id: null };
  const mine = heldOpenRoots(db, appId, callerEndpointId);
  const myParents = new Set(mine.values());
  for (const parent of heldOpenRoots(db, appId, targetEndpointId).values()) {
    // mine.has(parent): the caller holds the target's parent, so a parent may message the session doing its child work (deliberate: parent -> child admission).
    if (parent !== null && (mine.has(parent) || myParents.has(parent)))
      return { sibling: true, parent_work_id: parent };
  }
  return { sibling: false, parent_work_id: null };
}

export const workSiblingCheckOp = {
  name: "work.sibling_check",
  allowedScopes: ["agent"],
  permission: "register_endpoints",
  handler(context, payload, connection) {
    const request = parsePayload(payload);
    const startedAt = performance.now();
    validatedEndpoint(context.db, connection, {
      principalId: request.principal_id,
      endpointId: request.endpoint_id,
      processGeneration: request.process_generation,
    });
    const result = siblingOf(context.db, connection.appId, {
      callerEndpointId: request.endpoint_id,
      targetEndpointId: request.target_endpoint_id,
    });
    context.logger?.info({
      event: "work.sibling_check",
      params: {
        endpoint_id: request.endpoint_id,
        target_endpoint_id: request.target_endpoint_id,
      },
      result: {
        sibling: result.sibling,
        parent_work_id: result.parent_work_id,
      },
      status: "ok",
      latency_ms: Math.round(performance.now() - startedAt),
    });
    return { result };
  },
};
