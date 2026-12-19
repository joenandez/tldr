import { spawnSync } from "node:child_process";
import { accessSync, constants, existsSync, readFileSync } from "node:fs";
import { homedir } from "node:os";
import { memoryEvidence } from "../memory_evidence.mjs";
import { buildSubspaceMemoryLaunch } from "../subspace_memory_launch.mjs";
import {
  buildSubspaceProviderLaunch,
  subspaceHomeCandidates,
} from "../subspace_memory_provider.mjs";

// MemoryProvider for Subspace job memory: runs each job through the Subspace-provided wrapper.
const WRAPPER_UNAVAILABLE_RE =
  /\[helm-job-memory-wrapper\] grove env unavailable \(([^)]+)\)/;
const WRAPPER_PREFLIGHT_EXIT = 86;

const SCRUBBED_ENV =
  /^(GROVE_|SUBSPACE_|HELM_MEMORY_(CONTEXT|MODE)$|BACKSTORY_(CONTEXT|CONTEXT_LABEL|HOST_GATE)$)/;

export function scrubSubspaceMemoryEnv(env = {}) {
  const next = {};
  for (const [key, value] of Object.entries(env || {})) {
    if (!SCRUBBED_ENV.test(key)) next[key] = value;
  }
  return next;
}

function readHead(path) {
  try {
    return readFileSync(path, { encoding: "utf8", flag: "r" }).slice(0, 256);
  } catch {
    return "";
  }
}

function shebangInterpreter(head) {
  if (!head.startsWith("#!")) return null;
  return head.slice(2).split(/\r?\n/, 1)[0].trim().split(/\s+/, 1)[0];
}

export function isExecutableFile(path) {
  if (typeof path !== "string" || !path) return false;
  try {
    accessSync(path, constants.X_OK);
    const interpreter = shebangInterpreter(readHead(path));
    if (interpreter?.startsWith("/")) accessSync(interpreter, constants.X_OK);
    return true;
  } catch {
    return false;
  }
}

const WRAPPER_REASONS = Object.freeze({
  cwd_not_in_grove_db: "cwd_unmappable",
  grove_db_not_found: "no_provider",
});

export function reasonFromWrapperUnavailable(rawReason) {
  const reason = String(rawReason || "");
  if (Object.hasOwn(WRAPPER_REASONS, reason)) return WRAPPER_REASONS[reason];
  const entitlement =
    reason.includes("not_entitled") || reason.includes("not_enabled");
  return entitlement ? "not_entitled" : "provider_error";
}

export function wrapperDelegatesCommand({
  wrapperPath,
  cwd,
  env = {},
  requestedMode = "read+write",
} = {}) {
  if (!isExecutableFile(wrapperPath)) return false;
  const { wrapperEnv } = buildSubspaceProviderLaunch(
    env,
    scrubSubspaceMemoryEnv,
  );
  const launch = buildSubspaceMemoryLaunch({
    command: process.execPath,
    args: ["-e", `process.exit(${WRAPPER_PREFLIGHT_EXIT})`],
    env: wrapperEnv,
    cwd,
    requestedMode,
  });
  const result = spawnSync(wrapperPath, launch.args, {
    cwd,
    env: launch.env,
    encoding: "utf8",
    timeout: 10_000,
  });
  return !result.error && result.status === WRAPPER_PREFLIGHT_EXIT;
}

// Present when the job env names a Subspace home or a default home exists. No
// token is read here, so a machine without Subspace is never probed further.
function subspaceHomePresent(env = {}) {
  const explicit =
    typeof env.SUBSPACE_HOME === "string" ? env.SUBSPACE_HOME.trim() : "";
  return (
    Boolean(explicit) ||
    subspaceHomeCandidates(homedir()).some((home) => existsSync(home))
  );
}

function wrapperFailure(wrapper, preflight) {
  if (!wrapper) return { reason: "no_provider", notes: [] };
  if (!wrapperDelegatesCommand(preflight)) {
    return { reason: "provider_error", notes: ["wrapper_preflight_failed"] };
  }
  return null;
}

function plan({
  command,
  args = [],
  cwd,
  env = {},
  requestedMode = "read+write",
  wrapperPath = undefined,
}) {
  const evidence = (effectiveMode, reason, notes = []) =>
    memoryEvidence({ requestedMode, effectiveMode, reason, cwd, notes });
  if (requestedMode === "off") {
    const memory = evidence("off", "operator_off");
    return { command, args, env: scrubSubspaceMemoryEnv(env), memory };
  }
  const provider = buildSubspaceProviderLaunch(
    env,
    scrubSubspaceMemoryEnv,
    wrapperPath,
  );
  const { home, reason, candidates } = provider.selection;
  process.stderr.write(
    `${JSON.stringify({
      event: "subspace_home_selected",
      params: { home, reason, candidates },
    })}\n`,
  );

  const wrapper =
    typeof provider.wrapper === "string" && isExecutableFile(provider.wrapper)
      ? provider.wrapper
      : null;
  const failure = wrapperFailure(wrapper, {
    wrapperPath: wrapper,
    cwd,
    env: provider.wrapperEnv,
    requestedMode,
  });
  if (failure) {
    const memory = evidence("off", failure.reason, failure.notes);
    return { command, args, env: provider.directEnv, memory };
  }
  const launch = buildSubspaceMemoryLaunch({
    command,
    args,
    env: provider.wrapperEnv,
    cwd,
    requestedMode,
  });
  return {
    command: wrapper,
    args: launch.args,
    env: launch.env,
    memory: evidence("read+write", "ok"),
  };
}

function afterRun(memory, stderr = "") {
  if (!memory || memory.effective_mode !== "read+write") return memory;
  const match = String(stderr || "").match(WRAPPER_UNAVAILABLE_RE);
  if (!match) return memory;
  const reason = reasonFromWrapperUnavailable(match[1]);
  return {
    ...memory,
    effective_mode: "off",
    reason,
    workspace: null,
    read: false,
    write: false,
    notes: [...(memory.notes || []), `wrapper:${match[1]}`],
  };
}

// Only an explicit SUBSPACE_HOME is baked. The home is chosen per job launch
// (subspace_memory_provider.mjs); carrying the previous install's value
// forward would pin a home whose app may be closed and whose token expired.
function serviceEnv(env = process.env) {
  const home = env.SUBSPACE_HOME;
  if (!home && !subspaceHomePresent(env)) return { env: {}, activity: null };
  const data = home ? { source: "env", home } : { source: "none", home: null };
  return {
    env: home ? { SUBSPACE_HOME: home } : {},
    activity: { type: "service.subspace_home", kind: "service", data },
  };
}

export const subspaceMemoryProvider = Object.freeze({
  name: "subspace",
  // An explicit wrapper path, or an operator-off launch (the scrub of inherited
  // pane env belongs here), always plans through this provider.
  detect: ({ env, requestedMode, wrapperPath } = {}) =>
    wrapperPath !== undefined ||
    requestedMode === "off" ||
    subspaceHomePresent(env),
  // Inherited pane context is dropped on every launch, whether or not this provider plans it.
  scrubEnv: scrubSubspaceMemoryEnv,
  plan,
  afterRun,
  serviceEnv,
});
