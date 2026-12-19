// work.holder_check (acad-48 review M2): the caller-scoped, read-only answer to "do I hold this work?",
// which the CLI asks before `agent request --parent-work` registers a placeholder agent or opens a
// conversation. Same rule as the commit-time gate (parent_work.mjs heldOpenRoots, resume lineage
// included), which stays the authority. Never writes a row.

import { TightbeamError } from "../../protocol/envelope.mjs";
import { heldOpenRoots } from "../parent_work.mjs";
import { validatedEndpoint } from "./thread_list.mjs";

const FIELDS = [
  "principal_id",
  "endpoint_id",
  "process_generation",
  "parent_work_id",
];

function parsePayload(payload) {
  if (!payload || typeof payload !== "object" || Array.isArray(payload))
    throw new TightbeamError(
      "malformed_request",
      "work.holder_check payload must be an object",
      { field: "payload" },
    );
  const unknown = Object.keys(payload).find((key) => !FIELDS.includes(key));
  if (unknown)
    throw new TightbeamError(
      "malformed_request",
      `work.holder_check does not accept ${unknown}`,
      { field: unknown },
    );
  for (const field of ["principal_id", "endpoint_id", "parent_work_id"]) {
    if (typeof payload[field] !== "string" || payload[field].length === 0)
      throw new TightbeamError(
        "malformed_request",
        `${field} is required and must be a non-empty string`,
        { field },
      );
  }
  if (
    !Number.isInteger(payload.process_generation) ||
    payload.process_generation < 1
  )
    throw new TightbeamError(
      "malformed_request",
      "process_generation is required and must be a positive integer",
      { field: "process_generation" },
    );
  return payload;
}

export const workHolderCheckOp = {
  name: "work.holder_check",
  allowedScopes: ["agent"],
  permission: "register_endpoints",
  handler(context, payload, connection) {
    const request = parsePayload(payload);
    validatedEndpoint(context.db, connection, {
      principalId: request.principal_id,
      endpointId: request.endpoint_id,
      processGeneration: request.process_generation,
    });
    const holds = heldOpenRoots(
      context.db,
      connection.appId,
      request.endpoint_id,
    ).has(request.parent_work_id);
    context.logger?.info({
      event: "work.holder_check",
      params: {
        endpoint_id: request.endpoint_id,
        parent_work_id: request.parent_work_id,
      },
      result: { holds },
      status: "ok",
    });
    return { result: { holds } };
  },
};
