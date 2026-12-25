// Per-attempt session identity for the executor's capture paths. One tracker owns the
// shared line-buffered parser (adapters/identity_capture.mjs) for one launch: the pipe,
// file and foreground paths feed it their stdout, and the start-confirmation point
// confirms what it recorded. The link is provisional until then.

import { mergeAdapterSessionIdentity } from "./adapter_session_identity.mjs";
import {
  readAgentRunSession,
  setAgentRunSessionState,
  writeAgentRunSession,
} from "./agent_run_session.mjs";
import { captureSpecForAgent } from "./agent_capture_spec.mjs";
import { createIdentityCapture } from "./adapters/identity_capture.mjs";
import { failure as typedFailure } from "./adapters/identity_record.mjs";
import { tryBuildResumeBinding } from "./scheduled_resume_binding.mjs";
import {
  findSessionOwner,
  refreshSessionIdentityRuntime,
  recordMissingSessionIdentity,
  recordSessionIdentity,
} from "./session_identity_index.mjs";

const FAILURE_STATUSES = new Set(["conflict", "malformed", "foreign"]);

// A result whose identity failed strict capture: nothing may promote an id onto it.
export const hasIdentityFailure = (result) =>
  FAILURE_STATUSES.has(result?.session_identity_status);

// One structured line per identity decision (once per attempt, never per chunk).
export function logIdentity(event, params) {
  process.stderr.write(
    `[helm identity] ${JSON.stringify({ event, ...params })}\n`,
  );
}

// What a launch reports when its identity records failed strict capture.
function identityFailure({ status, reason, detail }) {
  return {
    status: "failure",
    error: `${reason}: ${detail}`,
    agent_session_required: true,
    session_identity_status: status,
    session_id: null,
  };
}

// A failure after a link was written marks that link failed and, for an adapter launch,
// leaves a failure row in the index that outlives any earlier resolved row.
function markFailed(ctx, failure) {
  const { agent, provider, jobId, runId, recorded } = ctx;
  logIdentity("identity_failed", {
    job: jobId,
    run: runId,
    provider: provider || agent,
    status: failure.status,
    reason: failure.reason,
  });
  if (!recorded || !jobId || !runId) return;
  setAgentRunSessionState({ jobId, runId, identityState: "failed" });
  if (!provider) return;
  recordSessionIdentity({
    runId,
    jobId,
    provider,
    source: "conflict",
    status: failure.status,
    reason: failure.reason,
    actualRuntime: recorded.runtime,
  });
}

// First sight of the id: a provisional link. The same id with a later runtime keeps the
// link's state and only learns the runtime.
function writeProvisionalLink(ctx, identity, pid) {
  const { agent, provider, jobId, runId, cwd, recorded } = ctx;
  const sameId = recorded?.session_id === identity.session_id;
  writeAgentRunSession({
    jobId,
    runId,
    sessionId: identity.session_id,
    agent,
    pid,
    cwd,
    provider: provider || agent,
    actualRuntime: identity.runtime,
    identityState: sameId ? null : "provisional",
  });
  logIdentity("identity_provisional", {
    job: jobId,
    run: runId,
    provider: provider || agent,
    actual_runtime: identity.runtime,
  });
}

// The runtime the stream named after the id was first recorded: link, origin and index follow.
function refreshRuntime({ provider, jobId, runId, recorded }, identity) {
  if (
    !recorded ||
    !identity?.runtime ||
    identity.runtime === recorded.runtime
  ) {
    return;
  }
  if (jobId && runId) {
    setAgentRunSessionState({ jobId, runId, actualRuntime: identity.runtime });
  }
  if (provider && runId) {
    refreshSessionIdentityRuntime({
      runId,
      provider,
      actualRuntime: identity.runtime,
      recorded:
        readAgentRunSession({ jobId, runId }).row?.identity_state ===
        "confirmed",
    });
  }
}

/**
 * @param {object} params
 * @param {string} params.agent      the runtime launched (its spec and fallback runtime)
 * @param {string|null} [params.provider]  the outer adapter, when an adapter launched it
 * @param {object|null} [params.capture]   the manifest capture spec; default is the agent's
 */
export function createIdentityTracker({
  agent,
  provider = null,
  capture = null,
  jobId = null,
  runId = null,
  cwd = null,
}) {
  const ctx = { agent, provider, jobId, runId, cwd, recorded: null };
  const spec = capture || captureSpecForAgent(agent);
  const parser = spec
    ? createIdentityCapture(spec, {
        runtime: agent,
        bind: { job_id: jobId, run_id: runId },
      })
    : null;
  return {
    agent,
    feed(chunk) {
      parser?.feed(chunk);
    },
    // The start signal once the output names a valid identity (recorded provisional), a
    // failure result when it broke strict capture, else null.
    startSignal(pid = null) {
      const result = parser?.result();
      if (result?.state === "failed") {
        markFailed(ctx, result.failure);
        return identityFailure(result.failure);
      }
      if (result?.state !== "captured") return null;
      const { identity } = result;
      const { recorded } = ctx;
      const changed =
        recorded?.session_id !== identity.session_id ||
        recorded?.runtime !== identity.runtime;
      if (changed && jobId && runId) writeProvisionalLink(ctx, identity, pid);
      ctx.recorded = identity;
      return {
        status: "started",
        session_id: identity.session_id,
        actual_runtime: identity.runtime,
        signal_source: "stdout_session_id",
        error: null,
      };
    },
    // The stream ended: a cut-off record or a conflict that surfaced after the start fails
    // the identity; otherwise the result gains the actual runtime.
    settle(result) {
      if (!parser) return result;
      parser.end();
      const final = parser.result();
      const done = final.state === "failed" ? final : refreshed(ctx, final);
      if (done.state === "failed") markFailed(ctx, done.failure);
      return settled(result, done);
    },
  };
}

// The late runtime refresh of every sink; an index that cannot take it fails the identity explicitly.
function refreshed(ctx, final) {
  try {
    refreshRuntime(ctx, final.identity);
    return final;
  } catch (error) {
    return {
      state: "failed",
      identity: null,
      failure: typedFailure("index_unreadable", error.message),
    };
  }
}

// The result once the stream ended: failed identity, or the actual runtime it named.
function settled(result, final) {
  if (final.state === "failed") {
    const failed = identityFailure(final.failure);
    return { ...result, ...failed, error: result.error || failed.error };
  }
  // identity_capture: the id this launch's own stdout named under strict capture (what a direct run confirms).
  return final.identity
    ? {
        ...result,
        actual_runtime: final.identity.runtime,
        identity_capture: final.identity,
      }
    : result;
}

function noteUnconfirmed({ jobId, runId }, reason) {
  setAgentRunSessionState({ jobId, runId, identityReason: reason });
}

function confirmSession({ jobId, runId }, actualRuntime) {
  setAgentRunSessionState({
    jobId,
    runId,
    identityState: "confirmed",
    actualRuntime,
  });
}

// The identity fields every adapter launch result carries. A typed failure (conflict,
// malformed, foreign) fails the result; an identity that is merely missing is the caller's call.
export function adapterSessionFields({
  adapter,
  prepared,
  finalized,
  identity,
}) {
  const resolved = identity.identity;
  return {
    session_id: resolved?.session_id || finalized.session_id,
    resume_command: resolved?.resume_command || finalized.resume_command,
    resume_cwd: resolved?.resume_cwd || finalized.resume_cwd,
    resume_confidence: resolved?.confidence || finalized.resume_confidence,
    resume_candidates: finalized.resume_candidates,
    session_identity_status: identity.status,
    ...(identity.unconfirmed && { session_identity_reason: identity.reason }),
    session_identity_source: resolved?.source || null,
    provider: adapter.name,
    actual_runtime: resolved?.runtime || finalized.runtime || null,
    injected_via: prepared.injected_via,
    strategy: prepared.strategy,
    ...(FAILURE_STATUSES.has(identity.status)
      ? {
          status: "failure",
          error: `${identity.reason}: ${adapter.name} identity failed strict capture`,
          agent_session_required: true,
          session_id: null,
        }
      : {}),
  };
}

const OWNER_FAILURES = {
  owned: { status: "foreign", reason: "session_identity_foreign" },
  unreadable: {
    status: "malformed",
    reason: "session_identity_index_unreadable",
  },
};

const ownerFailure = (owner, merged) => ({
  ok: false,
  ...OWNER_FAILURES[owner.status],
  identity: null,
  candidates: merged.candidates,
});

// Writes the resolved identity's index row (provisional until `confirmed`). `stamp(identity)` builds the launch
// binding: a launch that cannot describe itself stamps null.
export function storeResolved({
  base,
  merged,
  prepared,
  cwd,
  confirmed: asked,
  stamp,
}) {
  const { identity } = merged;
  const confirmed = asked && !merged.unconfirmed;
  // Only a confirmed identity carries the launch binding a scheduled wake is checked against.
  const resumeBinding = confirmed && stamp(identity);
  recordSessionIdentity({
    ...base,
    sessionId: identity.session_id,
    threadId: identity.thread_id,
    actualRuntime: identity.runtime || prepared?.runtime || null,
    identityState: confirmed ? "confirmed" : "provisional",
    resumeCommand: identity.resume_command,
    resumeCwd: identity.resume_cwd || cwd,
    resumeBinding,
    confidence: identity.confidence,
    source: identity.source,
    evidencePath: identity.evidence_path || null,
    reason: merged.unconfirmed ? merged.reason : null,
  });
  if (merged.unconfirmed) noteUnconfirmed(base, merged.reason);
  if (confirmed) confirmSession(base, identity.runtime || prepared?.runtime);
}

function recordUnresolved({ base, merged }) {
  if (merged.status === "missing") {
    recordMissingSessionIdentity({ ...base, reason: merged.reason });
  } else if (FAILURE_STATUSES.has(merged.status)) {
    recordSessionIdentity({
      ...base,
      source: "conflict",
      status: merged.status,
      reason: merged.reason,
    });
    setAgentRunSessionState({
      jobId: base.jobId,
      runId: base.runId,
      identityState: "failed",
    });
  }
}

// Merges the adapter's finalized identity with the hook's, rejects a session id already
// indexed to another attempt, and writes the index row. `confirmed` is true only at the
// start-confirmation point.
export function recordAdapterIdentityEvidence({
  adapter,
  job,
  prepared,
  finalized,
  hookIdentity = null,
  runResult = {},
  cwd = null,
  env = {},
  confirmed = false,
}) {
  let merged = mergeAdapterSessionIdentity({
    finalized,
    prepared,
    hookIdentity,
    sessionRequired: job.execution_hints?.session_required !== false,
  });
  const runId = env.HELM_RUN_ID || prepared?.run_id || null;
  const jobId = env.HELM_JOB_ID || job?.id || null;
  if (!runId || !jobId || !adapter?.name) return merged;
  const base = {
    runId,
    jobId,
    provider: adapter.name,
    pid: runResult.wrapper?.child_pid || null,
    processGroupId: runResult.wrapper?.process_group_id || null,
  };
  const sessionId = merged.ok && merged.identity?.session_id;
  const owner = sessionId
    ? findSessionOwner({ sessionId, runId, jobId })
    : { status: "free" };
  if (owner.status !== "free") {
    merged = ownerFailure(owner, merged);
    logIdentity("identity_failed", {
      job: jobId,
      run: runId,
      provider: adapter.name,
      status: merged.status,
      reason: merged.reason,
    });
  }
  if (merged.unconfirmed) {
    logIdentity("identity_hook_unbound_mismatch", {
      job: jobId,
      run: runId,
      provider: adapter.name,
      reason: merged.reason,
    });
  }
  if (merged.ok && merged.identity) {
    storeResolved({
      base,
      merged,
      prepared,
      cwd,
      confirmed,
      stamp: (identity) =>
        tryBuildResumeBinding(
          { job, provider: adapter.name, identity, prepared, cwd, env, jobId },
          { run_id: runId, job_id: jobId, provider: adapter.name },
        ),
    });
  } else {
    recordUnresolved({ base, merged });
  }
  return merged;
}
