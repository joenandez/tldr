// A direct agent process run's identity (command = an agent CLI, no provider), confirmed into the identity
// index through the same writer an adapter launch uses (storeResolved in executor_identity.mjs).

import { directLaunchOptions } from "./direct_launch_options.mjs";
import {
  hasIdentityFailure,
  logIdentity,
  storeResolved,
} from "./executor_identity.mjs";
import { tryBuildResumeBinding } from "./scheduled_resume_binding.mjs";
import { findSessionOwner } from "./session_identity_index.mjs";

// The identity this launch's own stdout named under strict capture, or null: a run that succeeded, or a start its
// stdout confirmed. A capture failure (conflict, malformed, foreign) is never an identity.
function capturedIdentity(result) {
  if (hasIdentityFailure(result)) return null;
  if (result.status === "started") {
    return result.signal_source === "stdout_session_id"
      ? { session_id: result.session_id, runtime: result.actual_runtime }
      : null;
  }
  return result.status === "success" ? (result.identity_capture ?? null) : null;
}

// The id the launch reported must be the one its stdout named.
const namesOne = (captured, result) =>
  Boolean(captured?.session_id) &&
  (!result.session_id || result.session_id === captured.session_id);

// Why a direct run's identity is not confirmed, in check order (the first that applies wins); the session's owner is
// looked up only when every other check passed. null: confirm it.
const SKIP_CHECKS = [
  ["no_captured_session", (c) => !c.named],
  ["no_run_env", (c) => !c.runId || !c.jobId],
  ["wrapped", (c) => Boolean(c.wrapper)],
  ["argv_unmapped", (c) => !c.options],
];
function skipReason(c) {
  const hit = SKIP_CHECKS.find(([, applies]) => applies(c));
  if (hit) return hit[0];
  const { status } = findSessionOwner({
    sessionId: c.sessionId,
    runId: c.runId,
    jobId: c.jobId,
  });
  return status === "free" ? null : `session_${status}`;
}

/**
 * Confirms a direct agent process run's strictly captured identity: one confirmed index row for (run, job), stamped
 * with the binding the run's own argv describes. A run whose argv cannot be mapped faithfully (an unknown flag, a
 * resumed session) or that a wrapper launched writes nothing: it may touch a session Helm does not own. Hook evidence
 * never confirms. A session id already indexed to another attempt (a job that resumes an earlier
 * session) is not confirmed, and the run is left as it ran.
 * @param {object} params
 * @param {string} params.agent    the runtime launched
 * @param {string[]} params.args   the argv it launched with
 * @param {string|null} [params.wrapper] "academy" | "shell" when the agent was not the command itself
 * @param {object} params.result   the launch result
 * @param {object} params.env      the run's child env (HELM_RUN_ID, HELM_JOB_ID, HELM_SCOPE_ID)
 */
export function confirmDirectRunIdentity({
  agent,
  args,
  wrapper = null,
  result,
  cwd,
  env = {},
}) {
  const captured = capturedIdentity(result);
  const { HELM_RUN_ID: runId, HELM_JOB_ID: jobId } = env;
  const options = wrapper ? null : directLaunchOptions(agent, args);
  const reason = skipReason({
    named: namesOne(captured, result),
    runId,
    jobId,
    wrapper,
    options,
    sessionId: captured?.session_id,
  });
  if (reason) {
    logIdentity("identity_not_confirmed", {
      job: jobId,
      run: runId,
      provider: agent,
      reason,
    });
    return;
  }
  storeResolved({
    base: {
      runId,
      jobId,
      provider: agent,
      pid: result.wrapper?.child_pid || null,
      processGroupId: result.wrapper?.process_group_id || null,
    },
    merged: {
      identity: {
        session_id: captured.session_id,
        thread_id: captured.session_id,
        runtime: captured.runtime || agent,
        resume_command: null,
        resume_cwd: cwd,
        confidence: "high",
        source: "adapter_stdout",
      },
    },
    cwd,
    confirmed: true,
    stamp: (identity) =>
      tryBuildResumeBinding(
        { job: null, provider: agent, identity, cwd, env, jobId, options },
        { run_id: runId, job_id: jobId, provider: agent },
      ),
  });
}
