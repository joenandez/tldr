// `last_failure` of the operator facts: the newest resume or launch failure of
// one work's holder chain, read from the records tldr already classifies (limit
// stamps and claim outcomes of its resume requests, failed attempts, and the
// holder's own transcript for a usage-limit stop). Pure reads.

import {
  lastLimitStop,
  readTailLines,
  transcriptSignature,
} from "../../runtimes/limit_transcript_records.mjs";
import { CAUSES } from "../holder_failed_notice.mjs";
import { transcriptLocator } from "../limit_transcript_locator.mjs";
import { ABANDONED_DELIVERY_OUTCOME } from "./claims_shared.mjs";
import { USAGE_LIMIT_REASON } from "./resume_fail.mjs";

// A released claim with no recorded reason: the launch failed and will be retried.
const LAUNCH_FAILED = "launch_failed";
const CHILD_EXITED = "child_exited";
// Codes that only say "it stopped": a current usage-limit stop explains them.
const UNEXPLAINED = new Set([LAUNCH_FAILED, CHILD_EXITED, "supervised_exit"]);
// Request reasons that record a routing decision, not a failure.
const NOT_FAILURES = new Set([
  "superseded",
  "predecessor_alive",
  "context_incomplete",
  ABANDONED_DELIVERY_OUTCOME,
]);

const marks = (ids) => ids.map(() => "?").join(", ");

// Codex's day folders are listed once per locator (about 50 ms on a busy host),
// so the works of one batch share a listing.
const LOCATOR_TTL_MS = 10_000;
let cached = null;
function recentLocator() {
  if (!cached || Date.now() - cached.at >= LOCATOR_TTL_MS)
    cached = { at: Date.now(), locator: transcriptLocator() };
  return cached.locator;
}

// A stop is among a transcript's last records, so a small tail finds it.
const STOP_TAIL_BYTES = 32 * 1024;
// The last read of each transcript, good while its size and mtime stay the same.
const stops = new Map();

export function resetTranscriptCacheForTest() {
  cached = null;
  stops.clear();
}

function fileStop(runtime, file) {
  const signature = transcriptSignature(file);
  const known = stops.get(file);
  if (known?.signature === signature) return known.stop;
  const stop = lastLimitStop(runtime, readTailLines(file, STOP_TAIL_BYTES));
  if (stops.size >= 1000) stops.clear();
  stops.set(file, { signature, stop });
  return stop;
}

function failureCode(reason) {
  if (NOT_FAILURES.has(reason)) return null;
  // `configuration_error` is a stderr word match that fires on a harmless warning.
  return reason === "configuration_error" ? CHILD_EXITED : reason;
}

function claimFailures(row) {
  const reason = row.reason === null ? null : failureCode(row.reason);
  const found = [];
  if (row.limit_refused_at)
    found.push({ code: USAGE_LIMIT_REASON, at: row.limit_refused_at });
  if (row.claim_state === "claimed" && row.outcome === "backoff")
    found.push({ code: "authentication_failed", at: row.claimed_at });
  // A failed request with no reason was retired (cancel, reroute), not refused.
  if (row.outcome === "failed" && (row.state !== "failed" || reason))
    found.push({ code: reason ?? LAUNCH_FAILED, at: row.released_at });
  if (row.state === "failed" && reason)
    found.push({ code: reason, at: row.updated_at });
  return found;
}

function requestFailures(db, { conversationId, ids }) {
  return db
    .prepare(
      `SELECT r.state AS state, r.replacement_failure_reason AS reason, r.updated_at AS updated_at,
              c.state AS claim_state, c.outcome AS outcome, c.claimed_at AS claimed_at,
              c.released_at AS released_at, c.limit_refused_at AS limit_refused_at
         FROM resume_requests r LEFT JOIN claims c ON c.resource_id = r.id AND c.resource_type = 'resume_request'
        WHERE r.conversation_id = ?
          AND (EXISTS (SELECT 1 FROM message_effects e WHERE e.message_id = r.message_id AND e.obligation_id IN (${marks(ids)}))
            OR EXISTS (SELECT 1 FROM deliveries d WHERE d.message_id = r.message_id AND d.source_obligation_id IN (${marks(ids)})))`,
    )
    .all(conversationId, ...ids, ...ids)
    .flatMap(claimFailures);
}

// The daemon's own verdict on a holder that ended (holder_failed_notice.mjs CAUSES).
function attemptFailures(nodes) {
  return nodes.flatMap((node) => {
    const kind = String(node.resolution_source ?? "").split(":")[0];
    if (node.resolution !== "failed" || !Object.hasOwn(CAUSES, kind)) return [];
    const code = kind === "usage_limit_expired" ? USAGE_LIMIT_REASON : kind;
    return [{ code, at: node.updated_at }];
  });
}

// When one holder's transcript ends on a usage-limit stop, else null.
// shortcut: cheap lookups only (Claude's cwd-named folder, Codex's last 8 day
// folders, listed at most every 10 s, the last 32 KB of the file), because this
// runs on the daemon's one thread; a full walk if an older session's stop, or a
// bigger tail if a stop buried under later bookkeeping, must show here.
function holderStop(db, { endpointId, logger }) {
  const endpoint = db
    .prepare(
      "SELECT runtime, provider_session_id, authority_reference FROM endpoints WHERE id = ?",
    )
    .get(endpointId);
  let stop = null;
  try {
    const file = recentLocator().find(
      endpoint?.runtime,
      endpoint?.provider_session_id,
      { cwd: endpoint?.authority_reference, shallow: true },
    );
    if (file) stop = fileStop(endpoint.runtime, file);
    else
      logger?.debug?.({
        event: "operator_last_failure.transcript_not_found",
        params: {
          endpoint_id: endpointId,
          runtime: endpoint?.runtime ?? null,
        },
        result: {
          reason: endpoint?.provider_session_id
            ? "no_transcript_file"
            : "no_provider_session_id",
        },
        status: "skipped",
      });
  } catch (error) {
    logger?.warn?.({
      event: "operator_last_failure.transcript_unreadable",
      params: { endpoint_id: endpointId },
      result: {
        code: error.code ?? null,
        message: error.message,
        stack: error.stack,
      },
      status: "skipped",
    });
  }
  return stop ? new Date(stop.at).toISOString() : null;
}

// The newest such stop among the sessions that hold the work now.
function transcriptStop(db, { nodes, logger }) {
  const holders = new Set(
    nodes
      .filter((node) => node.status === "open")
      .map((node) => node.custodian_endpoint_id)
      .filter(Boolean),
  );
  return (
    [...holders]
      .map((endpointId) => holderStop(db, { endpointId, logger }))
      .filter(Boolean)
      .sort()
      .at(-1) ?? null
  );
}

/** @returns {{code: string, at: string}|null} */
export function lastFailure(db, { root, nodes, logger }) {
  const ids = nodes.map((node) => node.id);
  if (ids.length === 0) return null;
  const recorded = [
    ...requestFailures(db, { conversationId: root.conversation_id, ids }),
    ...attemptFailures(nodes),
  ];
  const newest = recorded.reduce(
    (best, failure) => (!best || failure.at > best.at ? failure : best),
    null,
  );
  const stoppedAt =
    root.status === "open" ? transcriptStop(db, { nodes, logger }) : null;
  if (
    stoppedAt &&
    (!newest || newest.at <= stoppedAt || UNEXPLAINED.has(newest.code))
  )
    return {
      code: USAGE_LIMIT_REASON,
      at: newest && newest.at > stoppedAt ? newest.at : stoppedAt,
    };
  return newest;
}
