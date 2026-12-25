// An Academy agent whose home is on another host
// (homes.json verdict 'elsewhere') is never woken or spawned here. The caller
// runs this before any launch path (academy-wrapped, null-name, hosted Codex
// queue). No homes.json, or any other verdict, means not fenced.

import os from "node:os";
import path from "node:path";

import { isAgentId } from "../protocol/relay_wire.mjs";
import { readFenceSnapshot } from "../protocol/relay_gates.mjs";

export const REFUSAL_HOME_ELSEWHERE = "home_elsewhere";
// Report mode logs a request once; the set is cleared at this size so a long-lived daemon does not grow it without bound.
const FENCE_REPORTED_CAP = 1000;

/**
 * The Academy agent id a request belongs to: the endpoint's academy_agent_name,
 * else the first folder under <academy>/agents or <academy>/scratch that
 * contains the request's working directory (<academy> is $ACADEMY_HOME, else
 * ~/.academy), else null (not an Academy agent).
 * shortcut: a plain path prefix test, no symlink resolution; upgrade if an agent
 * home is ever reached through a link.
 */
export function academyAgentIdOf(
  request,
  { env = process.env, home = os.homedir() } = {},
) {
  const cwd = request.authority_reference;
  const academy = env.ACADEMY_HOME || path.join(home, ".academy");
  const roots = ["agents", "scratch"].map((dir) => path.join(academy, dir));
  const found = path.isAbsolute(String(cwd))
    ? roots.map((root) => idUnder(root, cwd)).find(Boolean)
    : null;
  return request.academy_agent_name || found || null;
}

// The first path segment of cwd below root, when it is a plausible agent id.
function idUnder(root, cwd) {
  const relative = path.relative(root, path.resolve(cwd));
  const id = relative.split(path.sep)[0];
  const inside = !relative.startsWith("..") && !path.isAbsolute(relative);
  return inside && isAgentId(id) ? id : null;
}

/** One read of homes.json and agents.json for a whole resumer tick. */
export const fenceSnapshotFor = (context) =>
  readFenceSnapshot({
    stateRoot: context.stateRoot,
    log: (entry) => context.logger?.warn?.(entry),
  });

/**
 * The agent id to refuse for this request, or null. Report mode (the default)
 * never refuses: it logs resumer_home_fenced {mode:"report"} once per request
 * and the wake goes ahead as today.
 */
export function fencedAgentOf(context, snapshot, request) {
  const id = academyAgentIdOf(request);
  if (!id || !snapshot.isFenced(id)) return null;
  if (snapshot.mode === "enforce") return id;
  const seen = (context.fenceReported ??= new Set());
  if (seen.size >= FENCE_REPORTED_CAP) seen.clear();
  if (!seen.has(request.id)) {
    seen.add(request.id);
    context.logger?.warn?.({
      event: "resumer_home_fenced",
      params: {
        resume_request_id: request.id,
        endpoint_id: request.endpoint_id,
        agent: id,
      },
      result: { mode: "report", outcome: "woken_anyway" },
      status: "reported",
    });
  }
  return null;
}

/**
 * Ends the wake with a cause the sender can see: the request fails with reason
 * home_elsewhere, the delivery fails (retrying here can never succeed), tracked
 * work is marked needs_attention, and the sender gets the resume-failed notice.
 * Returns the number of requests failed (1).
 */
export function refuseFencedHome({
  context,
  request,
  agentId,
  now,
  ops: {
    failRequest,
    surfaceLaunchFailure,
    stageTerminalFailureNotice,
    tellSendersNotWoken,
    releaseExhaustedTakeover,
  },
}) {
  failRequest(context.db, {
    requestId: request.id,
    now,
    refusal: {
      reason: REFUSAL_HOME_ELSEWHERE,
      attentionSource: "resume.home_elsewhere",
    },
  });
  const failed = surfaceLaunchFailure(context, {
    requestId: request.id,
    reason: REFUSAL_HOME_ELSEWHERE,
    attentionSource: "resume.home_elsewhere",
    cwdGone: true,
  });
  stageTerminalFailureNotice(context, { requestId: request.id });
  if (failed)
    tellSendersNotWoken(context, request, {
      reason: REFUSAL_HOME_ELSEWHERE,
      cause: "the agent's home is on another computer now",
    });
  if (request.reason === "availability_takeover")
    releaseExhaustedTakeover(context, { request, now });
  context.logger?.warn({
    event: "resumer_home_fenced",
    params: {
      resume_request_id: request.id,
      endpoint_id: request.endpoint_id,
      agent: agentId,
      runtime: request.runtime,
      request_reason: request.reason,
    },
    result: {
      mode: "enforce",
      reason: REFUSAL_HOME_ELSEWHERE,
      outcome: "failed",
      spawned: false,
    },
    status: "refused",
  });
  return 1;
}
