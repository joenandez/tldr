// The gate between a resumer wake and a launch, in two thin calls from runResumerTick.
// scheduledResumeDecide runs BEFORE the claim (right after the home-runtime check): not scheduled continues as before; a
// transient hold skips the request exactly as that check's own deferral does (nothing written: no claim, no attempt, no
// attention row, no in-memory memory of it); a definitive hold fails it there, as UNRESOLVABLE_HOME does; a launch keeps
// the decided binding. scheduledResumeRender runs after the invocation is built and the claim and token exist: pure
// argv, env and cwd (the binding's, verbatim), or the tick's own when the session is not scheduled.

import path from "node:path";

import {
  decideScheduledResume,
  renderScheduledResume,
} from "../../../scheduling/src/lib/scheduled_resume.mjs";
import { HOSTED_QUEUE_VEHICLE } from "./resumer.mjs";
import {
  academyPrincipalRef,
  admitHeldReport,
  endReadWake,
} from "./runtime_follows_home.mjs";
import { homeKey } from "./runtime_home_lookup.mjs";
import {
  REFUSAL_SCHEDULED_RESUME_HELD,
  SCHEDULED_RESUME_HELD_ATTENTION_PREFIX,
} from "./ops/resume_fail.mjs";

const text = (value) => typeof value === "string" && value.length > 0;
const strings = (value) =>
  Array.isArray(value) && value.every((item) => typeof item === "string");
const record = (value) =>
  value !== null && typeof value === "object" && !Array.isArray(value);
const unavailable = (detail) => ({
  kind: "hold",
  reason: "plan_unavailable",
  detail,
});

// Per verdict kind, what the resumer needs to act on it. Anything else is not a verdict.
const VERDICT_SHAPES = new Map([
  ["not_scheduled", () => true],
  ["hold", (verdict) => text(verdict.reason)],
  [
    "launch",
    (verdict) =>
      text(verdict.anchor) &&
      text(verdict.cwd) &&
      strings(verdict.argv) &&
      record(verdict.env),
  ],
]);

// Where Helm's identity index and jobs live, from the daemon's own environment: an explicit helmHome on the context, else
// HELM_HOME (the daemon's launch env), else the sibling of the default state root (~/.tldr-agents/tightbeam ->
// ~/.tldr-agents/helm), else under the state root. Never the account's live home by accident: a test's temp state
// root gets an empty Helm home, which reads as no scheduled sessions.
// shortcut: a custom state root without HELM_HOME reads <root>/helm; upgrade if a daemon is run that way beside real Helm.
function helmHomeOf(context, env = process.env) {
  const root = context.stateRoot;
  const base =
    root && path.basename(root) === "tightbeam" ? path.dirname(root) : root;
  return (
    context.helmHome ??
    env.HELM_HOME ??
    (base ? path.join(base, "helm") : undefined)
  );
}

// The Academy home check the plan makes, answered from the tick's pre-resolved lookups (liveRuntimes): the entry the tick
// filled for THIS request, keyed by the agent the plan asks about and the request's folder (authority_reference). Its cwd is
// the agent's home, which that folder need not be; the plan compares the home with the saved one by real path. Not looked
// up (or asked about another agent): null (the plan holds, home_unconfirmed); looked up and refused: throws (the plan
// holds, revoked). Another endpoint's lookup never answers.
const academyHomeFrom = (liveRuntimes, request) => (agent) => {
  const found = liveRuntimes?.get(homeKey(agent, request.authority_reference));
  if (found?.error) throw found.error;
  return found ?? null;
};

// A promise, a throw or an answer outside the contract is not a verdict: it holds as plan_unavailable and nothing
// launches (the invariant fails closed). The tick is synchronous, so a promise can never be awaited.
function checked(verdict) {
  if (typeof verdict?.then === "function") {
    Promise.resolve(verdict).catch(() => {});
    return unavailable("plan_returned_a_promise");
  }
  return VERDICT_SHAPES.get(verdict?.kind)?.(verdict)
    ? verdict
    : unavailable("verdict_outside_contract");
}

function askPlan({ context, planResume, input, request, liveRuntimes }) {
  const log = (line) => {
    try {
      context.logger?.info(JSON.parse(line));
    } catch {
      /* a log line never decides a launch */
    }
  };
  try {
    return checked(
      planResume(input, {
        helmHome: helmHomeOf(context),
        academyHome: academyHomeFrom(liveRuntimes, request),
        log,
      }),
    );
  } catch (error) {
    context.logger?.error({
      event: "resume.scheduled_resume_plan_failed",
      params: { resume_request_id: request.id },
      status: "error",
      code: error?.code,
      error: error?.message,
      stack: error?.stack,
    });
    // Messaging never breaks on Helm's side: only an endpoint Helm marked is held for a planner that cannot answer.
    return input.endpoint.helm_run_id
      ? unavailable("plan_threw")
      : { kind: "not_scheduled" };
  }
}

const safeReason = (reason) =>
  String(reason)
    .replace(/[^A-Za-z0-9_:-]/g, "_")
    .slice(0, 64);

// A replacement copies the held endpoint's launch mode, and the resumer launches only a headless session-less endpoint:
// an interactive one would wait forever, so it keeps the visible refusal instead.
// Only a hold that says "this exact session cannot be resumed faithfully" gets a replacement: the home is still the
// right place to answer. defaults_changed is one: the old session would run on stale defaults, while a new one starts on
// the home's current defaults, as every ordinary wake does. A hold that says "do not act here" (revoked, home_changed,
// not_run_root, permission_not_approved, plan_unavailable, ...) keeps the visible refusal: a plain session in that home
// would bypass the reason it was held.
const REPLACEABLE_HOLDS = new Set([
  "identity_unconfirmed",
  "binding_incomplete",
  "defaults_changed",
]);
// Never a transient hold (it may clear), nor one whose replacement would start in another home (foreign_home).
const replaceableHold = (verdict) =>
  verdict.transient !== true &&
  verdict.foreign_home !== true &&
  REPLACEABLE_HOLDS.has(verdict.reason);
const headless = (db, endpointId) =>
  db.prepare("SELECT launch_mode FROM endpoints WHERE id = ?").get(endpointId)
    ?.launch_mode === "non_interactive";

function logRecovery(
  context,
  { request, reason, verdict, vehicle, replacement },
) {
  context.logger?.[replacement ? "info" : "warn"]({
    event: "resume.scheduled_resume_hold_recovery",
    params: {
      resume_request_id: request.id,
      endpoint_id: request.endpoint_id,
      runtime: request.runtime,
      vehicle,
    },
    result: {
      reason,
      detail: safeReason(verdict.detail ?? "") || null,
      replacement_endpoint_id: replacement?.endpointId ?? null,
      moved_delivery_count: replacement?.moved_delivery_count ?? 0,
    },
    status: replacement ? "replaced" : "not_admitted",
  });
}

// Ends a held wake. The held session is never resumed, but its message is not dropped either: an ordinary wake
// first admits the cold replacement an unavailable exact session gets (a new session in the same home, briefed with the
// thread by recovery.context, adopting the unread deliveries; the held endpoint is superseded, so it never drives again).
// A takeover never admits one, nor does a session an app-server hosts (it may still be live there: a second writer). With no replacement it ends as refuseFencedHome ends a fenced wake: the request fails with
// the typed refusal, the delivery fails (retrying the same wake cannot succeed until the cause is fixed), tracked work
// needs attention, the sender is told, and a takeover is released. Nothing was launched or stamped, so nothing else is undone.
function endHeld(context, { request, now, verdict, vehicle, ops }) {
  const reason = safeReason(verdict.reason);
  const attentionSource = `${SCHEDULED_RESUME_HELD_ATTENTION_PREFIX}${reason}`;
  const admit =
    replaceableHold(verdict) &&
    request.reason !== "availability_takeover" &&
    vehicle !== HOSTED_QUEUE_VEHICLE &&
    headless(context.db, request.endpoint_id);
  const at = { request, now: now.toISOString() };
  if (admit && endReadWake(context.db, at)) return;
  // A report to the requester (an update, a result, a reply about its work) has no root of its own to recover.
  const replacement =
    (admit && admitHeldReport(context.db, at)) ||
    ops.failRequest(context.db, {
      requestId: request.id,
      now,
      admitReplacement: admit,
      refusal: { reason: REFUSAL_SCHEDULED_RESUME_HELD, attentionSource },
      logger: context.logger,
    });
  if (admit)
    logRecovery(context, { request, reason, verdict, vehicle, replacement });
  if (replacement) return;
  const failed = ops.surfaceLaunchFailure(context, {
    requestId: request.id,
    reason: REFUSAL_SCHEDULED_RESUME_HELD,
    attentionSource,
    // As endForGoneCwd: a session an app-server hosts keeps its delivery unread.
    cwdGone: vehicle !== HOSTED_QUEUE_VEHICLE,
  });
  ops.stageTerminalFailureNotice(context, { requestId: request.id });
  // The agent that sent it learns it, and why: the delivery failed here, or it waits unread in a session nothing wakes.
  if (failed || vehicle === HOSTED_QUEUE_VEHICLE)
    ops.tellSendersNotWoken(context, request, {
      reason: REFUSAL_SCHEDULED_RESUME_HELD,
      cause: `its scheduled run cannot be resumed (reason: ${reason})`,
      agentName: replaceableHold(verdict) ? request.academy_agent_name : null,
    });
  if (request.reason === "availability_takeover")
    ops.releaseExhaustedTakeover(context, { request, now });
  context.logger?.warn({
    event: "resume.scheduled_resume_held",
    params: {
      resume_request_id: request.id,
      endpoint_id: request.endpoint_id,
      runtime: request.runtime,
      request_reason: request.reason,
      vehicle,
    },
    result: {
      reason,
      detail: JSON.stringify(verdict.detail ?? null).slice(0, 300),
      outcome: "failed",
      spawned: false,
      // A takeover never waits, so a hold that could clear ends here too; the plan wrote no line for it.
      transient: verdict.transient === true,
      foreign_home: verdict.foreign_home === true,
    },
    status: "refused",
  });
}

// One daemon-level warning per window while any wake waits on a transient hold (an index or jobs file that cannot be
// read, a defaults file that cannot be read, a directory that has not answered): the waiting itself writes nothing, so
// this is its only trace. shortcut: no notice to the sender and no per-request record for a transient wait (a definitive
// hold is shown to the sender); upgrade if a wait must be visible per message.
const STALL_WARN_MS = 5 * 60_000;
const stalledAt = new WeakMap();
function noteStall(context, { verdict, now }) {
  const last = stalledAt.get(context);
  if (last !== undefined && now.getTime() - last < STALL_WARN_MS) return;
  stalledAt.set(context, now.getTime());
  context.logger?.warn({
    event: "resume.scheduled_resume_stalled",
    params: { window_ms: STALL_WARN_MS },
    result: {
      reason: safeReason(verdict.reason),
      detail: JSON.stringify(verdict.detail ?? null).slice(0, 300),
    },
    status: "stalled",
  });
}

const envFor = (context, request, { launchToken, ops }) =>
  ops.childEnv(context, launchToken, {
    placeholderEndpointId: request.session_id ? null : request.endpoint_id,
    principalRef: academyPrincipalRef(context.db, request),
  });
const vehicleOf = (hostedVehicle) =>
  hostedVehicle ? HOSTED_QUEUE_VEHICLE : "child";

// A hold ends the wake's turn without a claim: waits (transient: nothing written) or fails it (definitive, or any hold on an
// availability takeover). Always null: nothing launches.
function settleHold(context, { request, now, verdict, vehicle, summary, ops }) {
  const waits =
    verdict.transient === true && request.reason !== "availability_takeover";
  if (waits) noteStall(context, { verdict, now });
  else endHeld(context, { request, now, verdict, vehicle, ops });
  summary[waits ? "skipped" : "failed"] += 1;
  return null;
}

/**
 * Before the claim. Returns the decision to render (`{ verdict }`), or null when the request ended here: a transient hold
 * skips it (counted in `summary.skipped`, nothing written), a definitive hold, or a transient one on an availability
 * takeover (which never waits), fails it as refuseFencedHome does (counted in `summary.failed`; the takeover released).
 * A wake whose cwd is gone is not planned: the tick's own refusal for it runs next, ahead of any plan.
 * `ops.childEnv` builds the env the wake would launch with (no token yet); the rest end a held request.
 */
export function scheduledResumeDecide(
  context,
  {
    planResume = decideScheduledResume,
    liveRuntimes = null,
    request,
    hostedVehicle,
    cwd,
    now,
    summary,
    ops,
  },
) {
  if (cwd === null) return { verdict: { kind: "not_scheduled" } };
  const vehicle = vehicleOf(hostedVehicle);
  const input = {
    sessionId: request.session_id,
    runtime: request.runtime,
    endpoint: {
      academy_agent_name: request.academy_agent_name ?? null,
      helm_run_id: request.helm_run_id ?? null,
      helm_job_id: request.helm_job_id ?? null,
    },
    vehicle,
    permissionMode: request.academy_permission_mode ?? null,
    env: envFor(context, request, { launchToken: null, ops }),
    cwd,
  };
  const verdict = askPlan({
    context,
    planResume,
    input,
    request,
    liveRuntimes,
  });
  return verdict.kind === "hold"
    ? settleHold(context, { request, now, verdict, vehicle, summary, ops })
    : { verdict };
}

/**
 * After the claim, the invocation and the launch token: the launch this wake may make. The decided binding's argv, env
 * (plus the token) and cwd on a launch decision, exactly what the tick built when the session is not scheduled. Null when
 * the invocation has no place for a pinned option (the request is ended, counted in `summary.failed`).
 */
export function scheduledResumeRender(
  context,
  {
    decided,
    request,
    invocation,
    hostedVehicle,
    launchToken,
    cwd,
    now,
    summary,
    ops,
  },
) {
  const { verdict } = decided;
  if (verdict.kind === "not_scheduled")
    return {
      command: invocation.command,
      args: invocation.args,
      env: envFor(context, request, { launchToken, ops }),
      cwd,
    };
  const vehicle = vehicleOf(hostedVehicle);
  const rendered = renderScheduledResume(verdict, invocation);
  if (rendered.kind === "hold") {
    endHeld(context, { request, now, verdict: rendered, vehicle, ops });
    summary.failed += 1;
    return null;
  }
  context.logger?.info({
    event: "resume.scheduled_resume_launch",
    params: {
      resume_request_id: request.id,
      endpoint_id: request.endpoint_id,
      runtime: request.runtime,
      vehicle,
    },
    result: { decision: "launch_from_plan" },
    status: "ok",
  });
  return {
    command: rendered.command,
    args: rendered.args,
    env: { ...rendered.env, TIGHTBEAM_LAUNCH_TOKEN: launchToken },
    cwd: rendered.cwd,
  };
}
