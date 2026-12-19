// endpoint.subscribe — pushes endpoint.changed events for the caller's own
// endpoints under the authorities its register_endpoints grant covers.
// Connection-scoped and in-memory, like inbox.subscribe: a second subscribe
// on the same connection replaces the first, and a reconnect subscribes again.

import { TightbeamError } from "../../protocol/envelope.mjs";
import { listedAuthorities } from "./endpoint_list.mjs";

function parseAuthorityName(payload) {
  if (payload === undefined || payload === null) return null;
  if (typeof payload !== "object" || Array.isArray(payload))
    throw new TightbeamError(
      "malformed_request",
      "endpoint.subscribe payload must be an object",
      { field: "payload" },
    );
  const unknown = Object.keys(payload).find((key) => key !== "authority_name");
  if (unknown)
    throw new TightbeamError(
      "malformed_request",
      `endpoint.subscribe does not accept ${unknown}`,
      { field: unknown },
    );
  const name = payload.authority_name ?? null;
  if (name !== null && (typeof name !== "string" || name.length === 0))
    throw new TightbeamError(
      "malformed_request",
      "authority_name must be a non-empty string when present",
      { field: "authority_name" },
    );
  return name;
}

export const endpointSubscribeOp = {
  name: "endpoint.subscribe",
  allowedScopes: ["agent"],
  permission: "register_endpoints",
  handler(context, payload, connection) {
    const grant = connection.permissions.get("register_endpoints");
    const authorityName = parseAuthorityName(payload);
    const authorities = listedAuthorities(grant, authorityName);
    // authorityName is kept so a later permissions.set can recompute authorities.
    context.eventBus?.subscribeEndpoints({
      connection,
      appId: connection.appId,
      authorityName,
      authorities,
    });
    context.logger?.info({
      event: "endpoint_subscribe",
      app_id: connection.appId,
      params: { authority_count: authorities.length },
    });
    return { result: { subscribed: true } };
  },
};
