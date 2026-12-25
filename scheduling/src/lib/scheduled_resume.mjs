// One place that decides whether a session a scheduled run created may be woken unattended.
// The invariant: a wake runs with exactly the launch binding the run had (same home, cwd, actual runtime, approved
// permission, pinned model/effort, unchanged defaults), or not at all. Missing, conflicting or corrupt evidence
// holds. Nothing is inferred, defaulted or taken from report text: `resume_command` is never read here.
//
// Two halves share one runtime table: buildResumeBinding (the stamp Helm writes when a run's identity is confirmed,
// scheduled_resume_binding.mjs) and planScheduledResume (the check every unattended wake makes before it launches).
// The plan is a list of steps run in order; the first to return a plan ends it.

import { bindingGap } from "./scheduled_resume_binding.mjs";
import {
  RESUME_RUNTIMES,
  canonical,
  defaultsFingerprint,
  resolveRuntimeHome,
  resumeRuntimeName,
  withForeignHome,
} from "./scheduled_resume_runtimes.mjs";
import {
  insertOptions,
  optionArgv,
  optionsRuntimeGap,
  permissionGap,
} from "./scheduled_resume_argv.mjs";
import {
  canon,
  homeProblem,
  indexHold,
  jobProblem,
  markTransient,
  ownerOf,
} from "./scheduled_resume_evidence.mjs";
import {
  identityUnconfirmedDetail,
  lookupSessionIdentity,
  sessionIdentityIndexPath,
} from "./session_identity_index.mjs";
import { helmHome as defaultHelmHome } from "./store.mjs";

export {
  buildResumeBinding,
  BINDING_VERSION,
} from "./scheduled_resume_binding.mjs";
export {
  RESUME_RUNTIMES,
  resumeRuntimeName,
} from "./scheduled_resume_runtimes.mjs";

export const HOLD_REASONS = Object.freeze([
  "index_corrupt",
  "ambiguous",
  "binding_incomplete",
  "identity_unconfirmed",
  "revoked",
  "home_changed",
  "cwd_changed",
  "runtime_changed",
  "defaults_changed",
  "permission_not_approved",
  "not_run_root",
]);

const hold = (reason, detail = null) => ({ kind: "hold", reason, detail });
const isText = (value) => typeof value === "string" && value.length > 0;

function stepIndex(s) {
  s.owner = ownerOf(s);
  return (
    s.owner.hold ??
    (s.owner.none && !s.runId ? { kind: "not_scheduled" } : null)
  );
}

// A bridge child carries its run: only the run's confirmed root session may wake. A run whose root has no confirmed row
// yet proves nothing about this session: identity_unconfirmed, not "another session".
const isRoot = (root, s) =>
  root.row.session_id === s.sessionId &&
  (!s.endpoint.helm_job_id || s.endpoint.helm_job_id === root.row.job_id);

function runRootHold(root, s) {
  if (root.status === "unreadable") return indexHold(root);
  if (!root.ok || root.row.identity_state !== "confirmed")
    return hold("identity_unconfirmed", identityUnconfirmedDetail(root));
  return isRoot(root, s)
    ? null
    : hold("not_run_root", "endpoint_run_root_differs");
}

function stepRunRoot(s) {
  return s.runId
    ? runRootHold(lookupSessionIdentity({ path: s.path, runId: s.runId }), s)
    : null;
}

function stepIdentity(s) {
  const found = lookupSessionIdentity({ path: s.path, runId: s.owner.runId });
  s.row = found.row;
  if (found.status === "unreadable") return indexHold(found);
  const confirmed = found.ok && found.row.identity_state === "confirmed";
  return confirmed
    ? null
    : hold("identity_unconfirmed", identityUnconfirmedDetail(found));
}

function stepBinding(s) {
  s.binding = s.row.resume_binding;
  const gap = bindingGap(s.binding, s.sessionId);
  s.saved = resumeRuntimeName(s.binding?.actual_runtime);
  s.entry = RESUME_RUNTIMES[s.saved];
  return gap ? hold("binding_incomplete", gap) : null;
}

function stepAuthorized(s) {
  const { job_ref: ref, home } = s.binding;
  const why =
    jobProblem({ ref, deps: s.deps, helmHome: s.helmHome }) ??
    homeProblem({ home, deps: s.deps });
  return why ? hold("revoked", why) : null;
}

// A wake env that names no home var takes the saved one; one that names a different home is a change.
function homeChange({ binding, endpoint, env, entry, saved }) {
  const agent = endpoint?.academy_agent_name ?? null;
  if (binding.home.kind === "academy") {
    return agent === binding.home.agent ? null : "academy_agent_differs";
  }
  if (agent) return "academy_agent_not_saved";
  const now = entry ? resolveRuntimeHome(saved, env).explicit : null;
  return now === null || now === binding.home.vars[entry.homeVar]
    ? null
    : "runtime_home_differs";
}

function stepHome(s) {
  const why = homeChange(s);
  return why ? hold("home_changed", why) : null;
}

function stepCwd(s) {
  const same = isText(s.cwd) && canon(s.cwd) === canon(s.binding.cwd);
  return same ? null : hold("cwd_changed", "wake_cwd_differs");
}

function stepRuntime(s) {
  const wake = resumeRuntimeName(s.runtime);
  if (wake !== s.saved) return hold("runtime_changed", `${s.saved}->${wake}`);
  return s.entry ? null : hold("binding_incomplete", "unsupported_runtime");
}

function stepDefaults(s) {
  // The child carries the saved home var explicitly (the daemon's own env does not).
  const saved =
    s.binding.home.kind === "runtime" && s.binding.home.vars[s.entry.homeVar];
  s.launchEnv = saved ? { ...s.env, [s.entry.homeVar]: saved } : { ...s.env };
  let now;
  try {
    now = defaultsFingerprint({
      runtime: s.saved,
      paths: s.binding.defaults_paths,
      readFile: s.deps.readFile,
    });
  } catch (error) {
    // An unreadable defaults file proves nothing either way: wait, as for an edit in progress.
    return hold("defaults_changed", `unreadable:${error?.code ?? "error"}`);
  }
  return canonical(now) === canonical(s.binding.defaults)
    ? null
    : hold("defaults_changed", "fingerprint_differs");
}

function stepPermission(s) {
  const why = permissionGap(s.entry, s.binding.options.permission_mode, s);
  return why ? hold("permission_not_approved", why) : null;
}

function stepOptions(s) {
  const why = optionsRuntimeGap(s.binding, s.saved);
  return why ? hold("binding_incomplete", why) : null;
}

// The decided binding for a launch: the option argv (none on the hosted queue, which starts no process: the host owns
// the session), where it goes, and the saved env and cwd. Pure: rendering it into an invocation is renderScheduledResume.
function launchDecision(s) {
  const argv =
    s.vehicle === "app_server_queue"
      ? []
      : optionArgv(s.entry, s.binding.options);
  return argv
    ? {
        kind: "launch",
        argv,
        anchor: s.entry.anchor,
        env: s.launchEnv,
        cwd: s.binding.cwd,
      }
    : hold("binding_incomplete", "option_not_renderable");
}

/** The typed invocation of a launch decision: the option argv in front of the runtime's anchor, or a hold when the invocation has no place for it. */
export function renderScheduledResume(decision, { command, args }) {
  const typed = insertOptions({
    command,
    args,
    anchor: decision.anchor,
    argv: decision.argv,
  });
  return typed
    ? {
        kind: "launch",
        command,
        args: typed,
        env: decision.env,
        cwd: decision.cwd,
      }
    : hold("binding_incomplete", "option_not_renderable");
}

const STEPS = [
  stepIndex,
  stepRunRoot,
  stepIdentity,
  stepBinding,
  stepHome,
  stepAuthorized,
  stepCwd,
  stepRuntime,
  stepOptions,
  // Permission before defaults: a changed defaults file must never hide an unapproved permission (a defaults hold may
  // hand the message to a full-access replacement; a permission hold never does).
  stepPermission,
  stepDefaults,
];

function decide(input, deps) {
  const helmHome = deps.helmHome ?? defaultHelmHome();
  const s = {
    ...input,
    vehicle: input.vehicle ?? input.invocation?.vehicle,
    deps,
    helmHome,
    path: sessionIdentityIndexPath(helmHome),
    runId: input.endpoint?.helm_run_id ?? null,
  };
  for (const step of STEPS) {
    const done = step(s);
    if (done) return withForeignHome(done, s);
  }
  return launchDecision(s);
}

// Runs `make` and writes the one structured line every plan leaves.
function logged(input, deps, make) {
  const now = deps.now ?? Date.now;
  const started = now();
  const plan = markTransient(make());
  // A wake with no Helm evidence leaves no trace: it is every ordinary wake. A transient hold re-plans every tick; its
  // only trace is the resumer's throttled stall warn, never a line per tick.
  if (plan.kind === "not_scheduled" || plan.transient === true) return plan;
  const line = JSON.stringify({
    component: "helm",
    event: "scheduled_resume_plan",
    params: {
      session_id: input.sessionId,
      runtime: input.runtime,
      vehicle: input.vehicle ?? input.invocation?.vehicle ?? null,
      helm_run_id: input.endpoint?.helm_run_id ?? null,
    },
    result: {
      kind: plan.kind,
      reason: plan.reason ?? null,
      detail: plan.detail ?? null,
      transient: plan.transient === true,
    },
    status: plan.kind === "hold" ? "held" : "ok",
    latency: now() - started,
  });
  (deps.log ?? ((text) => process.stderr.write(`${text}\n`)))(line);
  return plan;
}

/**
 * The decision a wake needs before it claims anything: needs no invocation.
 * @param {object} input
 * @param {string} input.sessionId
 * @param {string} input.runtime       the runtime this wake would launch
 * @param {{academy_agent_name: ?string, helm_run_id: ?string, helm_job_id: ?string}} input.endpoint
 * @param {"child"|"app_server_queue"} input.vehicle
 * @param {?string} input.permissionMode the wake's own permission mode where the request carries one (copilot)
 * @param {object} input.env           the env the wake would launch with (without its launch token)
 * @param {string} input.cwd           the cwd the wake would launch in
 * @param {object} [deps]              helmHome, academyHome (sync: {cwd, runtime} | null unconfirmed | throws refused), readJob, readFile, log, now (tests)
 * @returns {{kind:"not_scheduled"}|{kind:"launch",argv,anchor,env,cwd}|{kind:"hold",reason,detail,transient?,foreign_home?}}
 */
export function decideScheduledResume(input, deps = {}) {
  return logged(input, deps, () => decide(input, deps));
}

/** Decide, then render into `input.invocation` ({command, args, vehicle}): the whole plan in one call. */
export function planScheduledResume(input, deps = {}) {
  return logged(input, deps, () => {
    const decision = decide(input, deps);
    return decision.kind === "launch"
      ? renderScheduledResume(decision, input.invocation)
      : decision;
  });
}
