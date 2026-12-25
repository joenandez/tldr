// A scheduled Academy job runs on the runtime its agent's home names at RUN time. Only a stamped explicit pin
// (the user passed --academy-runtime) keeps its stored runtime; an inferred or legacy unstamped record follows the home.
// The answer is used for this run only: nothing is persisted and no job is re-registered.
//
// A failed lookup never falls back to the stored runtime. A directory that may answer later is held under its own
// reason (academy_directory_unavailable) and retried by Helm's hold mechanism (held_at_exit: holdOnFailure). A refusal
// no retry changes (draft, unknown agent, invalid name), an unlaunchable runtime, and options the new runtime rejects
// fail fast and unheld.

import { mkdirSync, writeFileSync } from "node:fs";
import { dirname } from "node:path";

import { delegationFor } from "./provider_delegation.mjs";
import {
  delegatedRuntimeOptionErrors,
  effectiveModel,
} from "./runtime_options.mjs";
import { modelFits } from "./runtime_option_catalog.mjs";
import { helmRuntimeOf } from "./integrations/academy_provider.mjs";

// An explicit pin's folder lookup is best effort and never holds a run for long.
export const HOME_DIR_LOOKUP_TIMEOUT_MS = 3_000;
// Matches academy_directory's own sync lookup (15 s).
export const LOOKUP_TIMEOUT_MS = 15_000;
export const DIRECTORY_UNAVAILABLE = "academy_directory_unavailable";

const FAILURES = {
  unavailable: (code) => `${DIRECTORY_UNAVAILABLE}:${code}`,
  refused: (code) => `academy_runtime_lookup_refused:${code}`,
  unsupported: (code) => `academy_runtime_unsupported:${code}`,
  options: (code) => `runtime_options_incompatible:${code}`,
};

function warn(event, fields) {
  process.stderr.write(
    `${JSON.stringify({ ts: new Date().toISOString(), level: "warn", event, ...fields })}\n`,
  );
}

async function directoryLookup(name, signal) {
  const { lookupAcademyAgentAt } = await import(
    "../../../messaging/src/integrations/academy_directory.mjs"
  );
  return lookupAcademyAgentAt(name, null, { signal });
}

// One in-flight lookup per agent name and timeout: a burst of jobs firing together spawns one `academy list`, not one each,
// but a pinned job's short best-effort lookup never shares (and so never shortens or lengthens) a follow-home lookup's
// timer. Nothing is kept once it settles.
const inFlight = new Map();
function lookupOnce(lookup, name, timeoutMs = LOOKUP_TIMEOUT_MS) {
  const key = `${name}\0${timeoutMs}`;
  if (!inFlight.has(key)) {
    const pending = Promise.resolve()
      .then(() => lookup(name, AbortSignal.timeout(timeoutMs)))
      .finally(() => inFlight.delete(key));
    inFlight.set(key, pending);
  }
  return inFlight.get(key);
}

// The line Helm's hold classifier reads as a retryable directory failure (holdable_failure.mjs).
const unavailableLine = (message) =>
  JSON.stringify({ type: "helm.academy_directory_unavailable", message });

// An unknown agent will not appear by retrying inside this run's deadline: it is a refusal like a draft.
const isDefinitive = (error) =>
  error?.definitive === true ||
  /unknown Academy agent/i.test(error?.message ?? "");

function failureResult({ job, opts, kind, code, message, cause = null }) {
  const held = kind === "unavailable";
  warn("academy_runtime_follow_failed", {
    job_id: job.id,
    agent: job.execution_hints?.provider_config?.academy_agent,
    code: held ? "directory_unavailable" : code,
    kind,
    message,
    status: held ? "deferred" : "failed",
  });
  const stdout = held ? unavailableLine(message) : "";
  if (opts?.logPaths?.stdout) {
    mkdirSync(dirname(opts.logPaths.stdout), { recursive: true });
    writeFileSync(opts.logPaths.stdout, `${stdout}\n`, "utf8");
  }
  return {
    status: "failure",
    error: FAILURES[kind](code),
    stdout,
    stderr: message,
    exit_code: null,
    duration_ms: 0,
    cause,
    // Which provider a hold is filed under: the run never reached a runtime.
    ...(held && { held_provider: "unknown" }),
  };
}

// The home the lookup resolved, for this run's resume binding only (in memory, like the runtime).
function withHomeDir(job, homeDir, extra = {}) {
  const hints = job.execution_hints;
  return {
    ...job,
    execution_hints: {
      ...hints,
      provider_config: {
        ...hints.provider_config,
        ...extra,
        academy_home_at_run: homeDir,
      },
    },
  };
}

// The run's one effective model (both pin sources, resolved by effectiveModel) goes through the one fit rule: it stays
// only where it certainly fits, and is then carried in the canonical field, so another runtime's id never reaches this
// runtime's launch or its wake binding.
function fitToRuntime(job, runtime, homeDir) {
  const hints = job.execution_hints;
  const model = effectiveModel(job);
  const keep = model !== null && modelFits(model, runtime);
  const { model: _stored, ...rest } = hints;
  const { runtime_options: stored, ...config } = hints.provider_config;
  const { model: _typed, ...options } = stored ?? {};
  return {
    ...job,
    // Normalized jobs mirror the pin here. Keep the legacy fallback in sync.
    ...(job.execution && {
      execution: { ...job.execution, model: keep ? model : null },
    }),
    execution_hints: {
      ...rest,
      ...(keep && { model }),
      provider_config: {
        ...config,
        ...(Object.keys(options).length > 0 && { runtime_options: options }),
        academy_runtime: runtime,
        academy_home_at_run: homeDir,
      },
    },
  };
}

async function homeRuntime(job, delegation, opts) {
  const agent = job.execution_hints.provider_config.academy_agent;
  const lookup = opts.lookupAcademyAgent ?? directoryLookup;
  let runtime;
  let dir;
  try {
    const row = await lookupOnce(lookup, agent);
    runtime = helmRuntimeOf(row?.runtime);
    dir = typeof row?.cwd === "string" ? row.cwd : null;
  } catch (error) {
    const kind = isDefinitive(error) ? "refused" : "unavailable";
    const code = error?.code ?? "lookup_error";
    const message = error?.message ?? "lookup failed";
    const cause = message;
    return {
      failure: failureResult({ job, opts, kind, code, message, cause }),
    };
  }
  if (delegation.runtimes.includes(runtime)) return { runtime, dir };
  const message = `the home runs ${runtime}, which Helm cannot launch`;
  const failure = failureResult({
    job,
    opts,
    kind: "unsupported",
    code: runtime,
    message,
  });
  return { failure };
}

function fittedJob(job, { runtime, dir }, opts) {
  const fitted = fitToRuntime(job, runtime, dir);
  const errors = delegatedRuntimeOptionErrors(fitted);
  if (errors.length === 0) return { job: fitted };
  const message = `the stored options do not fit the home's runtime ${runtime}: ${errors.join(", ")}`;
  const code = errors.join(",");
  return {
    failure: failureResult({ job, opts, kind: "options", code, message }),
  };
}

// An explicit pin keeps its runtime (the rule is untouched); this asks the directory only for the home folder the
// resume binding records. Any error, a missing folder or a slow answer leaves the job exactly as stored: the binding then
// holds as it did before (binding_incomplete), and the run is never failed or kept waiting for it.
async function pinnedHomeDir(job, opts) {
  const agent = job.execution_hints.provider_config.academy_agent;
  try {
    const lookup = opts.lookupAcademyAgent ?? directoryLookup;
    const row = await lookupOnce(lookup, agent, HOME_DIR_LOOKUP_TIMEOUT_MS);
    return typeof row?.cwd === "string" && row.cwd
      ? withHomeDir(job, row.cwd)
      : job;
  } catch (error) {
    warn("academy_home_dir_lookup_skipped", {
      job_id: job.id,
      agent,
      code: error?.code ?? "lookup_error",
      status: "skipped",
    });
    return job;
  }
}

/**
 * @returns {Promise<{job: object, failure?: object}>} the job to run (an in-memory copy for a followed home) or a
 *   pre-launch failure result.
 */
export async function resolveAcademyRuntimeAtRun(job, opts = {}) {
  const hints = job?.execution_hints;
  const config = hints?.provider_config;
  const delegation =
    hints?.provider === "academy" ? delegationFor("academy") : null;
  const follows =
    delegation &&
    config?.academy_agent &&
    config.academy_runtime_source !== "explicit";
  if (!follows) {
    const explicit = delegation && config?.academy_agent;
    return { job: explicit ? await pinnedHomeDir(job, opts) : job };
  }
  const home = await homeRuntime(job, delegation, opts);
  const resolved = home.failure ? home : fittedJob(job, home, opts);
  return resolved.failure ? { job, failure: resolved.failure } : resolved;
}
