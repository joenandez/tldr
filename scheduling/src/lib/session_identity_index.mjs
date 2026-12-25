import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { readRowsFor, readRowsLenient } from "./session_identity_rows.mjs";
import { helmHome } from "./store.mjs";

const VALID_SOURCES = new Set([
  "adapter_stdout",
  "adapter_minted",
  "session_start_hook",
  "missing",
  "conflict",
]);

function nowIso() {
  return new Date().toISOString();
}

function requireString(value, name) {
  if (typeof value !== "string" || !value.trim()) {
    throw new TypeError(`${name} is required`);
  }
  return value.trim();
}

function optionalString(value) {
  if (value === undefined || value === null) return null;
  return String(value);
}

function optionalInteger(value) {
  if (value === undefined || value === null) return null;
  const parsed = Number(value);
  return Number.isInteger(parsed) && parsed > 0 ? parsed : null;
}

export function sessionIdentityIndexPath(home = helmHome()) {
  return join(home, "sessions", "identity-index.jsonl");
}

function appendJsonl(path, row) {
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, `${JSON.stringify(row)}\n`, { flag: "a", mode: 0o600 });
}

function normalizeSource(source) {
  const value = requireString(source, "source");
  if (!VALID_SOURCES.has(value)) {
    throw new TypeError(`unsupported session identity source: ${value}`);
  }
  return value;
}

function normalizeIdentityRow({
  runId,
  jobId,
  provider,
  pid = null,
  processGroupId = null,
  sessionId = null,
  threadId = null,
  actualRuntime = null,
  identityState = null,
  resumeCommand = null,
  resumeCwd = null,
  resumeBinding = null,
  confidence = null,
  source,
  status = null,
  evidencePath = null,
  reason = null,
  now = nowIso,
} = {}) {
  const normalizedSource = normalizeSource(source);
  return {
    version: "1.0",
    run_id: requireString(runId, "runId"),
    job_id: requireString(jobId, "jobId"),
    provider: requireString(provider, "provider"),
    pid: optionalInteger(pid),
    process_group_id: optionalInteger(processGroupId),
    session_id: optionalString(sessionId),
    thread_id: optionalString(threadId),
    actual_runtime: optionalString(actualRuntime),
    identity_state: optionalString(identityState),
    resume_command: optionalString(resumeCommand),
    resume_cwd: optionalString(resumeCwd),
    // Written only for a confirmed identity (scheduled_resume.mjs); rows from before it have none.
    ...(resumeBinding && { resume_binding: resumeBinding }),
    confidence: optionalString(confidence),
    source: normalizedSource,
    status:
      status ||
      (normalizedSource === "missing" || normalizedSource === "conflict"
        ? normalizedSource
        : "resolved"),
    evidence_path: optionalString(evidencePath),
    reason: optionalString(reason),
    recorded_at: now(),
  };
}

export function recordSessionIdentity({
  home = helmHome(),
  path = sessionIdentityIndexPath(home),
  ...row
} = {}) {
  const normalized = normalizeIdentityRow(row);
  appendJsonl(path, normalized);
  return { path, row: normalized };
}

// Later evidence named the runtime of an identity already indexed: append the latest resolved
// row again with it (the index is append-only; lookups read the last resolved row).
export function refreshSessionIdentityRuntime({
  home = helmHome(),
  path = sessionIdentityIndexPath(home),
  runId,
  provider,
  actualRuntime,
  recorded = false,
} = {}) {
  const last = readRowsFor(path, runId)
    .filter(
      (row) =>
        row.run_id === runId &&
        row.provider === provider &&
        row.status === "resolved",
    )
    .at(-1);
  // `recorded`: the start was confirmed, so this attempt's row was written and a missing one was lost.
  // An unconfirmed attempt may simply not be indexed yet (a fast exit): its row is written at finalize.
  if (!last && recorded) throw new Error("session_identity_index_unreadable");
  if (!last || last.actual_runtime === actualRuntime) return null;
  // The binding was stamped for the earlier runtime (its home and defaults): it no longer describes this one, so a
  // wake holds (binding_incomplete) rather than trusting it.
  const { resume_binding: _stale, ...kept } = last;
  appendJsonl(path, {
    ...kept,
    actual_runtime: actualRuntime,
    recorded_at: nowIso(),
  });
  return last;
}

export function recordMissingSessionIdentity({
  home = helmHome(),
  path = sessionIdentityIndexPath(home),
  reason = "session_identity_missing",
  ...row
} = {}) {
  return recordSessionIdentity({
    home,
    path,
    ...row,
    source: "missing",
    status: "missing",
    reason,
  });
}

const FAILED_STATUSES = new Set(["conflict", "malformed", "foreign"]);

// Whether a session id is free, or already indexed to another (job, run) attempt:
// { status: "free" | "owned" | "unreadable", row }. An index that cannot be read proves
// nothing, so it is "unreadable", never "free": that is the whole file failing to read, or a
// row that does not parse yet names the candidate id (it might be the owner); other bad
// rows are skipped with one warn each.
// I2 must add an exemption bound to the resume's recorded target; a resume-prefixed job id proves nothing.
export function findSessionOwner({
  home = helmHome(),
  path = sessionIdentityIndexPath(home),
  sessionId,
  runId,
  jobId = null,
} = {}) {
  const all = sessionId ? readRowsLenient(path) : [];
  if (all === null) return { status: "unreadable", row: null };
  const bad = all.filter((row) => row.unparsed);
  const owner = all
    .filter((row) => row.status === "resolved" && row.session_id === sessionId)
    .find((row) => row.run_id !== runId || row.job_id !== jobId);
  const mightOwn = bad.some(({ raw }) => raw.includes(sessionId));
  const status = (owner && "owned") || (mightOwn && "unreadable") || "free";
  return { status, row: owner ?? null };
}

function resolveConflict(rows) {
  const resolved = rows.filter((row) => row.status === "resolved");
  const sessions = new Set(
    resolved.map((row) => row.session_id).filter((value) => value),
  );
  const threads = new Set(
    resolved.map((row) => row.thread_id).filter((value) => value),
  );
  return sessions.size > 1 || threads.size > 1;
}

export function lookupSessionIdentity({
  home = helmHome(),
  path = sessionIdentityIndexPath(home),
  runId,
  provider = null,
} = {}) {
  const normalizedRunId = requireString(runId, "runId");
  let all;
  try {
    all = readRowsFor(path, normalizedRunId);
  } catch (error) {
    return {
      ok: false,
      status: "unreadable",
      kind: error.kind ?? "unreadable",
      reason: error.message,
      row: null,
      rows: [],
      path,
    };
  }
  const rows = all.filter(
    (row) =>
      row.run_id === normalizedRunId &&
      (provider === null || row.provider === provider),
  );
  if (rows.length === 0) {
    return {
      ok: false,
      status: "missing",
      reason: "session_identity_missing",
      row: null,
      rows: [],
      path,
    };
  }
  // A failure row (late conflict, malformed or foreign record) outlives an earlier resolved row.
  const failed = rows.find((row) => FAILED_STATUSES.has(row.status));
  if (failed && !resolveConflict(rows)) {
    return {
      ok: false,
      status: failed.status,
      reason: failed.reason || `session_identity_${failed.status}`,
      row: failed,
      rows,
      path,
    };
  }
  if (resolveConflict(rows)) {
    return {
      ok: false,
      status: "conflict",
      reason: "session_identity_conflict",
      row: null,
      rows,
      path,
    };
  }
  const row = [...rows].reverse().find((entry) => entry.status === "resolved");
  if (!row) {
    return {
      ok: false,
      status: rows.at(-1)?.status || "missing",
      reason: rows.at(-1)?.reason || "session_identity_missing",
      row: rows.at(-1) || null,
      rows,
      path,
    };
  }
  return {
    ok: true,
    status: "resolved",
    reason: "session_identity_resolved",
    row,
    rows,
    path,
  };
}

/**
 * The hold detail for a lookup that is not a confirmed identity. A row written before identity_state existed says
 * nothing about its session: "legacy_unconfirmed", apart from a provisional row (its lookup status). Such a
 * wake falls back to a replacement session; the row is never rewritten.
 */
export function identityUnconfirmedDetail(found) {
  const legacy = found.ok && !found.row.identity_state;
  return legacy ? "legacy_unconfirmed" : found.status;
}
