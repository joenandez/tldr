import {
  isOwnerCaptureSourceFor,
  ownerCaptureSpec,
} from "../runtimes/owner_capture_spec.mjs";

// The one ownership-fact contract shared by registration and portable state.
// A tuple is either absent in full (no liveness evidence) or a complete
// runtime-hook observation bound to the endpoint generation that owns it.
//
// Item 42 C (2026-09-29): the tuple is LIVENESS evidence only. Nothing in
// Tightbeam signals an owner process any more — a live interactive owner
// keeps its session and only gets work enqueued; a gone owner is the proof
// that lets the daemon resume the session headlessly. Every runtime with a
// capture spec records it from its installed hook (the hook's first
// non-shell ancestor is the runtime process that owns the transcript).

export const OWNER_PROCESS_FIELDS = Object.freeze([
  "owner_process_pid",
  "owner_process_start_identity",
  "owner_process_group_id",
  "owner_process_capture_source",
  "owner_process_generation",
]);

export const MAX_OWNER_START_IDENTITY_LENGTH = 256;
export const MAX_PROCESS_ID = 2_147_483_647;

// The capture source a runtime's hook stamps and registration accepts: its
// spec's (runtimes/owner_capture_spec.mjs). `record` is the registry's record
// for `runtime`: capture and registration are exact. Stored rows are read
// registry-free (ownerProcessTupleIssue below), so every reader judges one row
// alike; the source on a stored row is a label, not authority.
export function ownerCaptureSourceForRuntime(runtime, record = null) {
  return ownerCaptureSpec(runtime, record)?.source ?? null;
}

/**
 * The OS start identity as both sides compare it: `ps -o lstart=` under
 * LC_ALL=C, whitespace runs collapsed. The hook that captures and the
 * daemon that re-observes may run under different locales and column
 * padding, and a byte difference there must never read as a new process.
 */
export function normalizeStartIdentity(value) {
  return typeof value === "string" ? value.trim().replace(/\s+/g, " ") : "";
}

/**
 * Liveness of one recorded owner against one observation. The same PID
 * with the same start identity is the same process; an absent PID, or a PID
 * the OS has reused for a process that started at another instant, means
 * the recorded owner is gone. The process group is recorded for operators
 * but is not identity: a process may legitimately move groups, and a
 * non-detached child (a Subspace app-server) shares its parent's group.
 */
export function ownerProcessLiveness(row, observed) {
  // `pending`: no process snapshot fresh enough yet (process_table.mjs); neither alive nor gone.
  const undecided = observed?.unavailable
    ? "unavailable"
    : observed?.pending
      ? "pending"
      : null;
  if (undecided) return undecided;
  if (!observed) return "gone";
  return observed.pid === row.owner_process_pid &&
    normalizeStartIdentity(observed.startIdentity) ===
      normalizeStartIdentity(row.owner_process_start_identity)
    ? "alive"
    : "gone";
}

function nullable(value) {
  return value === null || value === undefined;
}

export function ownerProcessTupleIsAbsent(row) {
  return OWNER_PROCESS_FIELDS.every((field) => nullable(row[field]));
}

export function ownerProcessTupleIsComplete(row) {
  return OWNER_PROCESS_FIELDS.every((field) => !nullable(row[field]));
}

export function ownerProcessTupleIssue(row, { runtime, processGeneration }) {
  if (ownerProcessTupleIsAbsent(row)) return null;
  if (!ownerProcessTupleIsComplete(row))
    return "owner process tuple must be all-null or complete";
  if (!isOwnerCaptureSourceFor(runtime, row.owner_process_capture_source)) {
    return "owner process tuple is not a supported runtime hook observation";
  }
  if (
    !Number.isInteger(row.owner_process_pid) ||
    row.owner_process_pid < 1 ||
    row.owner_process_pid > MAX_PROCESS_ID ||
    !Number.isInteger(row.owner_process_group_id) ||
    row.owner_process_group_id < 1 ||
    row.owner_process_group_id > MAX_PROCESS_ID ||
    typeof row.owner_process_start_identity !== "string" ||
    row.owner_process_start_identity.trim().length === 0 ||
    row.owner_process_start_identity.length > MAX_OWNER_START_IDENTITY_LENGTH
  ) {
    return "owner process tuple contains unsupported facts";
  }
  if (
    !Number.isInteger(row.owner_process_generation) ||
    row.owner_process_generation < 1 ||
    row.owner_process_generation !== processGeneration
  ) {
    return "owner_process_generation does not match process_generation";
  }
  return null;
}

export function sameOwnerProcessTuple(a, b) {
  return OWNER_PROCESS_FIELDS.every((field) => a[field] === b[field]);
}
