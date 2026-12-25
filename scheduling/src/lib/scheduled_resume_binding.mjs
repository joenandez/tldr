// The resume binding (version 1) a run's confirmed identity is stamped with, and the check that a stored
// binding is whole. The wake plan (scheduled_resume.mjs) trusts only a binding that passes bindingGap.

import { isAbsolute } from "node:path";

import {
  RESUME_RUNTIMES,
  defaultsFingerprint,
  defaultsPaths,
  resolveRuntimeHome,
  resumeRuntimeName,
} from "./scheduled_resume_runtimes.mjs";
import {
  effectiveRuntimeOptions,
  resolveOptionTarget,
} from "./runtime_options.mjs";

export const BINDING_VERSION = 1;
const OPTION_FIELDS = ["model", "reasoning_effort", "permission_mode"];

/**
 * The options the run launched with: what insertRuntimeOptionArgv rendered, per field, after fitToRuntime.
 * null = not pinned (or not a field the runtime's spec takes).
 */
function effectiveOptions(job, target) {
  const stored = effectiveRuntimeOptions(job);
  const spec = target.spec;
  const pick = (field) =>
    spec?.[field] && typeof stored?.[field] === "string" ? stored[field] : null;
  return Object.fromEntries(OPTION_FIELDS.map((field) => [field, pick(field)]));
}

/**
 * The stamp for a confirmed run identity. `env` is the run's child env; the Academy home dir is the one the run-time
 * lookup resolved (null when the run did not look one up). `options` is what a launch that has no job to read them
 * from (a direct agent process run) read off its own argv.
 */
export function buildResumeBinding({
  job,
  provider,
  identity,
  prepared = null,
  cwd,
  env = {},
  jobId = null,
  options = null,
}) {
  const runtime = identity.runtime || prepared?.runtime || null;
  const actual = resumeRuntimeName(runtime);
  const config = job?.execution_hints?.provider_config;
  const agent =
    job?.execution_hints?.provider === "academy" ? config?.academy_agent : null;
  const entry = RESUME_RUNTIMES[actual];
  const childEnv = { ...process.env, ...env };
  const target = resolveOptionTarget(provider, config);
  const academyDir = agent ? (config?.academy_home_at_run ?? null) : null;
  const vars = entry
    ? { [entry.homeVar]: resolveRuntimeHome(actual, childEnv).explicit }
    : {};
  const paths = entry
    ? defaultsPaths({ runtime: actual, env: childEnv, academyDir })
    : null;
  return {
    version: BINDING_VERSION,
    session_id: identity.session_id,
    actual_runtime: entry ? actual : runtime,
    provider,
    cwd: identity.resume_cwd || cwd || null,
    home: agent
      ? { kind: "academy", agent, dir: academyDir }
      : { kind: "runtime", vars },
    options: options ?? effectiveOptions(job, target),
    // The runtime whose option spec rendered `options`: options pinned for another runtime never reach a wake.
    options_runtime: resumeRuntimeName(target.runtime ?? provider),
    defaults: paths && defaultsFingerprint({ runtime: actual, paths }),
    // The files `defaults` hashed, by absolute path: a wake hashes these again, not paths of its own env.
    defaults_paths: paths,
    job_ref: {
      scope_id: env.HELM_SCOPE_ID || null,
      job_id: jobId ?? job?.id ?? null,
    },
  };
}

const isText = (value) => typeof value === "string" && value.length > 0;
const isPath = (value) => isText(value) && isAbsolute(value);

function homeWhole({ home, actual_runtime: runtime }) {
  if (home?.kind === "academy") return isText(home.agent) && isPath(home.dir);
  if (home?.kind !== "runtime") return false;
  const [only, ...rest] = Object.entries(home.vars ?? {});
  const want = RESUME_RUNTIMES[resumeRuntimeName(runtime)]?.homeVar;
  return (
    Boolean(only) &&
    rest.length === 0 &&
    only[0] === want &&
    (only[1] === null || isPath(only[1]))
  );
}

const optionsWhole = ({ options }) =>
  OPTION_FIELDS.every(
    (field) =>
      options &&
      field in options &&
      (options[field] === null || isText(options[field])),
  );

const defaultsWhole = ({ defaults }) =>
  Boolean(defaults) &&
  typeof defaults === "object" &&
  Object.keys(defaults).length > 0 &&
  Object.values(defaults).every(isText);

const pathsWhole = ({ defaults, defaults_paths: paths }) =>
  Boolean(paths) &&
  typeof paths === "object" &&
  Object.keys(paths).sort().join() ===
    Object.keys(defaults ?? {})
      .sort()
      .join() &&
  Object.values(paths).every(isPath);

// Each field a wake relies on, in the order a gap is reported.
const WHOLE = [
  ["version", (b) => b.version === BINDING_VERSION],
  ["session_id", (b, sessionId) => b.session_id === sessionId],
  ["actual_runtime", (b) => isText(b.actual_runtime)],
  ["provider", (b) => isText(b.provider)],
  ["cwd", (b) => isPath(b.cwd)],
  ["home", homeWhole],
  ["options", optionsWhole],
  ["options_runtime", (b) => isText(b.options_runtime)],
  ["defaults", defaultsWhole],
  ["defaults_paths", pathsWhole],
  ["job_ref", (b) => isText(b.job_ref?.scope_id) && isText(b.job_ref?.job_id)],
];

/** The first field a stored binding lacks (or "binding"), or null when it is whole. */
export function bindingGap(binding, sessionId) {
  if (!binding || typeof binding !== "object") return "binding";
  return WHOLE.find(([, whole]) => !whole(binding, sessionId))?.[0] ?? null;
}

/**
 * buildResumeBinding for the run's identity row: a stamp that cannot be built (an unreadable defaults file) is logged
 * and null, never thrown, so the identity row is still written (a wake of it then holds binding_incomplete).
 */
export function tryBuildResumeBinding(input, where) {
  try {
    return buildResumeBinding(input);
  } catch (error) {
    process.stderr.write(
      `${JSON.stringify({
        component: "helm",
        level: "error",
        event: "resume_binding_unbuildable",
        params: where,
        status: "error",
        code: error?.code ?? null,
        error: error?.message,
        stack: error?.stack,
      })}\n`,
    );
    return null;
  }
}
