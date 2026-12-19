// endpoint.register's owner_process: validated against the capture spec this daemon has for the runtime.
import { TightbeamError } from "../../protocol/envelope.mjs";
import {
  MAX_OWNER_START_IDENTITY_LENGTH,
  MAX_PROCESS_ID,
  normalizeStartIdentity,
  ownerCaptureSourceForRuntime,
} from "../owner_process_contract.mjs";

const isProcessId = (value) =>
  Number.isInteger(value) && value >= 1 && value <= MAX_PROCESS_ID;
const isStartIdentity = (value) =>
  typeof value === "string" &&
  value.trim().length > 0 &&
  value.length <= MAX_OWNER_START_IDENTITY_LENGTH;

const hasFacts = (owner) =>
  isProcessId(owner.pid) &&
  isProcessId(owner.process_group_id) &&
  isStartIdentity(owner.start_identity);

const refuse = (message) =>
  new TightbeamError("malformed_request", message, { field: "owner_process" });

// Shape and facts, whatever the capture source: checked before anything is dropped, so a malformed owner_process is
// refused even for a runtime this daemon has no spec for.
function assertOwnerFacts(owner, providerSessionId) {
  if (
    typeof owner !== "object" ||
    Array.isArray(owner) ||
    providerSessionId === null
  ) {
    throw refuse(
      "owner_process requires a session-backed complete proven owner snapshot",
    );
  }
  const fields = [
    "pid",
    "start_identity",
    "process_group_id",
    "capture_source",
  ];
  if (
    Object.keys(owner).length !== fields.length ||
    Object.keys(owner).some((field) => !fields.includes(field))
  ) {
    throw refuse("owner_process contains unsupported or partial facts");
  }
  if (!hasFacts(owner) || typeof owner.capture_source !== "string") {
    throw refuse(
      "owner_process is not a complete supported runtime hook observation",
    );
  }
}

// A hook that captured an owner for a runtime this daemon has no capture spec for is spec skew (a newer plugin
// against an older daemon, a Copilot binding computed against another file copy): the session registers without
// liveness evidence rather than being refused. A source that mismatches a spec the daemon DOES have still throws.
export function registeredOwnerProcess(
  context,
  payload,
  { storedRuntime, providerSessionId },
) {
  const owner = payload.owner_process ?? null;
  if (owner === null) return null;
  assertOwnerFacts(owner, providerSessionId);
  const expected = ownerCaptureSourceForRuntime(
    storedRuntime,
    context.runtimeRegistry?.get?.(storedRuntime),
  );
  if (expected === null) {
    context.logger?.warn?.({
      event: "endpoint_owner_process_dropped",
      params: { runtime: storedRuntime },
      result: "no_capture_spec",
      status: "degraded",
    });
    return null;
  }
  if (owner.capture_source !== expected) {
    throw refuse(
      "owner_process is not a complete supported runtime hook observation",
    );
  }
  return {
    pid: owner.pid,
    start_identity: normalizeStartIdentity(owner.start_identity),
    process_group_id: owner.process_group_id,
    capture_source: expected,
  };
}

// A re-register whose owner was dropped (no spec) leaves the session's owner truly unknown: the previous owner's
// tuple and exit proof go with it, so retirement, takeover and resume cannot act on a process this row no longer
// vouches for. The same transaction as the register.
export function clearDroppedOwner(context, existing, now) {
  if (existing.owner_process_pid === null) return;
  const cleared = context.db
    .prepare(
      `UPDATE endpoints SET owner_process_pid = NULL, owner_process_start_identity = NULL, owner_process_group_id = NULL,
              owner_process_capture_source = NULL, owner_process_generation = NULL, owner_process_exited_at = NULL, updated_at = ?
        WHERE id = ? AND process_generation = ? AND state IN ('idle', 'busy', 'retiring')`,
    )
    .run(now, existing.id, existing.process_generation).changes;
  context.logger?.info?.({
    event: "endpoint_owner_process_cleared",
    endpoint_id: existing.id,
    params: { prior_state: existing.state },
    result: cleared === 1 ? "cleared" : "row_moved",
    status: "ok",
  });
}
