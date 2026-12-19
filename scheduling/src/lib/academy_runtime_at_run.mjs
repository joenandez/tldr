// tldr-40: a scheduled Academy job runs on the runtime its agent's home names at RUN time. Only a stamped explicit pin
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
import { delegatedRuntimeOptionErrors } from "./runtime_options.mjs";
import { PROVIDER_SPECS } from "./runtime_option_catalog.mjs";
import { helmRuntimeOf } from "./integrations/academy_provider.mjs";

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

// One in-flight lookup per agent name: a burst of jobs firing together spawns one `academy list`, not one each.
// Nothing is kept once it settles.
const inFlight = new Map();
function lookupOnce(lookup, name) {
  if (!inFlight.has(name)) {
    const pending = Promise.resolve()
      .then(() => lookup(name, AbortSignal.timeout(LOOKUP_TIMEOUT_MS)))
      .finally(() => inFlight.delete(name));
    inFlight.set(name, pending);
  }
  return inFlight.get(name);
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

// A model id belongs to a runtime when that runtime's catalog lists it, else by its well-known prefix. An id that
// is neither (a custom or new model) is kept: only a certain mismatch is dropped.
const MODEL_PREFIX = {
  claude: /^(claude|opus|sonnet|haiku|fable)/i,
  codex: /^(gpt-|o\d|codex)/i,
};
function modelFamily(model) {
  for (const [runtime, spec] of Object.entries(PROVIDER_SPECS)) {
    if (spec.model?.values.includes(model)) return runtime;
  }
  return (
    Object.keys(MODEL_PREFIX).find((r) => MODEL_PREFIX[r].test(model)) ?? null
  );
}
const modelFits = (model, runtime) => {
  const family = modelFamily(model);
  return family === null ? runtime !== "copilot" : family === runtime;
};

function fitToRuntime(job, runtime) {
  const hints = job.execution_hints;
  const provider_config = {
    ...hints.provider_config,
    academy_runtime: runtime,
  };
  const { model, ...rest } = hints;
  const keepModel =
    model === undefined || model === null || modelFits(model, runtime);
  return {
    ...job,
    execution_hints: {
      ...rest,
      ...(keepModel && model !== undefined && { model }),
      provider_config,
    },
  };
}

async function homeRuntime(job, delegation, opts) {
  const agent = job.execution_hints.provider_config.academy_agent;
  const lookup = opts.lookupAcademyAgent ?? directoryLookup;
  let runtime;
  try {
    const row = await lookupOnce(lookup, agent);
    runtime = helmRuntimeOf(row?.runtime);
  } catch (error) {
    const kind = isDefinitive(error) ? "refused" : "unavailable";
    const code = error?.code ?? "lookup_error";
    const message = error?.message ?? "lookup failed";
    const cause = message;
    return {
      failure: failureResult({ job, opts, kind, code, message, cause }),
    };
  }
  if (delegation.runtimes.includes(runtime)) return { runtime };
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

function fittedJob(job, runtime, opts) {
  const fitted = fitToRuntime(job, runtime);
  const errors = delegatedRuntimeOptionErrors(fitted);
  if (errors.length === 0) return { job: fitted };
  const message = `the stored options do not fit the home's runtime ${runtime}: ${errors.join(", ")}`;
  const code = errors.join(",");
  return {
    failure: failureResult({ job, opts, kind: "options", code, message }),
  };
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
  if (!follows) return { job };
  const home = await homeRuntime(job, delegation, opts);
  const resolved = home.failure ? home : fittedJob(job, home.runtime, opts);
  return resolved.failure ? { job, failure: resolved.failure } : resolved;
}
