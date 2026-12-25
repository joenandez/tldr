import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  existsSync,
  cpSync,
  mkdirSync,
  readFileSync,
  realpathSync,
  statSync,
} from "node:fs";
import { join, resolve } from "node:path";
import { writeJsonAtomic, appendJsonLine } from "./durable_file_io.mjs";
import { emitParseSampleIfLarge } from "./perf_attribution.mjs";
import { upsertDueProjectionForScope } from "./dispatch_due_projection.mjs";
import {
  assertHelmHomeCreatable,
  assertHelmHomeUsable,
  defaultHelmHome,
} from "./state_root.mjs";
export * from "./state_root.mjs";

// Pure: derive a linked git-worktree's name (or null for the primary checkout
// or a non-repo). A linked worktree's git-dir lives under <main>/.git/worktrees/
// <name> while common-dir is the shared <main>/.git, so they differ; for the
// primary checkout they are the same path.
export function deriveWorktreeName({ gitDir, commonDir, toplevel } = {}) {
  if (!gitDir || !commonDir || !toplevel) return null;
  if (resolve(gitDir) === resolve(commonDir)) return null;
  const name = String(toplevel).split("/").filter(Boolean).pop();
  return name || null;
}

// Pure: resolve the global runtime home. An explicit HELM_HOME always wins;
// otherwise every checkout, including linked worktrees, uses the single
// production home. Isolated daemon development is opt-in through the
// dev-daemon command path, which sets HELM_HOME explicitly.
export function helmHomeFor({ envHome } = {}) {
  if (envHome) return envHome;
  return defaultHelmHome();
}

let _worktreeCache = { cwd: null, name: null };
// Detect the current linked-worktree name from the invocation cwd, cached per
// cwd (git subprocess, so we avoid re-running it on every helmHome() call).
// Safe fallback to null (primary/default home) when git is unavailable or this is not
// a repo. Only consulted when HELM_HOME is unset, so the launchd daemon (which
// bakes HELM_HOME into its env) and all tests (which set HELM_HOME) are unaffected.
export function worktreeName() {
  const cwd = process.cwd();
  if (_worktreeCache.cwd === cwd) return _worktreeCache.name;
  let name = null;
  try {
    const run = (args) =>
      execFileSync("git", args, {
        cwd,
        encoding: "utf8",
        stdio: ["ignore", "pipe", "ignore"],
      }).trim();
    name = deriveWorktreeName({
      gitDir: resolve(cwd, run(["rev-parse", "--git-dir"])),
      commonDir: resolve(cwd, run(["rev-parse", "--git-common-dir"])),
      toplevel: run(["rev-parse", "--show-toplevel"]),
    });
  } catch {
    name = null;
  }
  _worktreeCache = { cwd, name };
  return name;
}

// Every Helm path derives from this resolver (or identity.mjs getHelmHome()),
// so it carries the state-root guards: no path under the default home while
// the legacy ~/.helm is a real directory, and none inside the live home under
// node --test (state_root.mjs assertHelmHomeUsable).
export function helmHome() {
  return assertHelmHomeUsable(
    helmHomeFor({
      envHome: process.env.HELM_HOME,
      worktreeName: worktreeName(),
    }),
  );
}

export function globalRuntimeRoot() {
  return helmHome();
}

export function serviceRoot() {
  return join(globalRuntimeRoot(), "service");
}

export function eventsRoot() {
  return join(globalRuntimeRoot(), "events");
}

export function workspacesRoot() {
  return join(globalRuntimeRoot(), "workspaces");
}

export function scopesRegistryPath() {
  return join(globalRuntimeRoot(), "scopes.json");
}

export function daemonHealthStatePath() {
  return join(serviceRoot(), "health-state.json");
}

export function secretsPath() {
  return join(globalRuntimeRoot(), "secrets.json");
}

export function resolveScope({ cwd = process.cwd() }) {
  if (typeof cwd !== "string") {
    throw new TypeError(
      `resolveScope: cwd must be a string, received ${typeof cwd} (${cwd}). Did you pass --cwd without a value?`,
    );
  }
  // Canonicalize via realpath so callers passing a symlink alias (e.g. `/var`
  // on macOS where `process.cwd()` returns `/private/var`) hash to the same
  // scope as ambient process.cwd(). Falls back to resolve() if the path
  // doesn't exist yet (e.g. init creating a fresh workspace).
  const projectRoot = canonicalizeCwd(cwd);
  const base = {
    cwd: projectRoot,
    scope_id: projectRoot,
  };
  return {
    ...base,
    storage_root: scopeRuntimeRoot(base),
    legacy_storage_root: join(projectRoot, ".helm"),
  };
}

function canonicalizeCwd(cwd) {
  const resolved = resolve(cwd);
  try {
    return realpathSync(resolved);
  } catch {
    return resolved;
  }
}

export function scopeHash(scopeOrId) {
  const id = typeof scopeOrId === "string" ? scopeOrId : scopeOrId.scope_id;
  return createHash("sha1").update(String(id)).digest("hex");
}

export function scopeRuntimeRoot(scope) {
  return join(workspacesRoot(), scopeHash(scope));
}

export function scopeMetaPath(scope) {
  return join(scopeRuntimeRoot(scope), "scope.json");
}

export function jobsPath(scope) {
  return join(scope.storage_root, "jobs.json");
}

export function dispatchIndexPath(scope) {
  return join(scope.storage_root, "jobs.dispatch-index.json");
}

export function runtimePath(scope) {
  return join(scopeRuntimeRoot(scope), "runtime.json");
}

export function activeRunsPath(scope) {
  return join(scopeRuntimeRoot(scope), "active-runs.json");
}

export function reaperStatePath(scope) {
  return join(scopeRuntimeRoot(scope), "reaper-state.json");
}

export function heartbeatMetaPath(scope) {
  return join(scopeRuntimeRoot(scope), "heartbeat.json");
}

export function locksDir(scope) {
  return join(scopeRuntimeRoot(scope), "locks");
}

export function logsDir(scope) {
  return join(scopeRuntimeRoot(scope), "logs");
}

export function jobLogsDir(scope, jobId) {
  return join(logsDir(scope), String(jobId));
}

export function runLogPaths(scope, jobId, runId) {
  const base = join(jobLogsDir(scope, jobId), String(runId));
  return {
    stdout: `${base}.stdout.log`,
    stderr: `${base}.stderr.log`,
  };
}

export function canonicalEventsPathFor(timestamp = new Date().toISOString()) {
  const day = new Date(timestamp).toISOString().slice(0, 10);
  return join(eventsRoot(), `${day}.jsonl`);
}

export function ensureGlobalRuntimeDirs() {
  assertHelmHomeCreatable(globalRuntimeRoot());
  mkdirSync(globalRuntimeRoot(), { recursive: true });
  mkdirSync(serviceRoot(), { recursive: true });
  mkdirSync(eventsRoot(), { recursive: true });
  mkdirSync(workspacesRoot(), { recursive: true });
}

export function ensureWorkspaceConfigDir(scope) {
  assertHelmHomeCreatable(globalRuntimeRoot());
  mkdirSync(scope.storage_root, { recursive: true });
  migrateLegacyWorkspaceConfig(scope);
}

export function legacyWorkspaceStorageRoot(scope) {
  const cwd = typeof scope === "string" ? scope : scope?.cwd;
  if (!cwd) return null;
  return join(resolve(cwd), ".helm");
}

function copyPathIfMissing(source, target) {
  if (!source || !target || !existsSync(source) || existsSync(target)) return;
  cpSync(source, target, {
    recursive: true,
    force: false,
    errorOnExist: false,
  });
}

function migrateLegacyWorkspaceConfig(scope) {
  const legacyRoot =
    scope.legacy_storage_root || legacyWorkspaceStorageRoot(scope);
  if (!legacyRoot) return;
  if (resolve(legacyRoot) === resolve(scope.storage_root)) return;
  if (!existsSync(legacyRoot)) return;

  copyPathIfMissing(join(legacyRoot, "jobs.json"), jobsPath(scope));
}

const SCOPE_META_FIELDS = ["scope_id", "scope_hash", "cwd", "storage_root"];

// scope.json is identity, not liveness: write it only when missing or when a
// structural field changes. It used to be rewritten (with a fresh updated_at)
// on every runtime save and read, which flooded fseventsd.
export function saveScopeMeta(scope) {
  ensureGlobalRuntimeDirs();
  mkdirSync(scopeRuntimeRoot(scope), { recursive: true });
  const path = scopeMetaPath(scope);
  const next = {
    version: "1.0",
    scope_id: scope.scope_id,
    scope_hash: scopeHash(scope),
    cwd: scope.cwd,
    storage_root: scope.storage_root,
  };
  const current = readJsonIfExists(path, null);
  if (
    current?.version === next.version &&
    SCOPE_META_FIELDS.every((field) => current[field] === next[field])
  ) {
    return false;
  }
  writeJsonAtomic(path, { ...next, updated_at: new Date().toISOString() });
  return true;
}

export function ensureScopeRuntimeDirs(scope) {
  ensureGlobalRuntimeDirs();
  mkdirSync(scopeRuntimeRoot(scope), { recursive: true });
  mkdirSync(locksDir(scope), { recursive: true });
  mkdirSync(logsDir(scope), { recursive: true });
  saveScopeMeta(scope);
}

export function ensureSchedulerDirs(scope) {
  ensureWorkspaceConfigDir(scope);
  ensureScopeRuntimeDirs(scope);
}

export function readJsonIfExists(path, fallback = null) {
  if (!existsSync(path)) return fallback;
  try {
    return JSON.parse(readFileSync(path, "utf8"));
  } catch {
    return fallback;
  }
}

export { writeJsonAtomic, appendJsonLine };

export function loadJobs(scope) {
  ensureWorkspaceConfigDir(scope);
  return loadJobsReadOnly(scope);
}

export function loadJobsReadOnly(scope) {
  if (!existsSync(jobsPath(scope))) return [];
  const parsed = JSON.parse(readFileSync(jobsPath(scope), "utf8"));
  if (!parsed || !Array.isArray(parsed.jobs)) return [];
  return parsed.jobs;
}

function compactDispatchJob(job) {
  return {
    id: job?.id,
    state: {
      enabled: job?.state?.enabled,
      next_run_at: job?.state?.next_run_at,
      infrastructure_deferred_slot: job?.state?.infrastructure_deferred_slot,
      infrastructure_deferred_reason:
        job?.state?.infrastructure_deferred_reason,
    },
    meta: {
      updated_at: job?.meta?.updated_at,
    },
  };
}

export function compactDispatchIndexForJobs(jobs) {
  return {
    version: "1.0",
    source: "jobs.json",
    jobs: Array.isArray(jobs) ? jobs.map(compactDispatchJob) : [],
  };
}

function jobsSourceStat(scope) {
  try {
    const source = statSync(jobsPath(scope));
    return {
      source_mtime_ms: source.mtimeMs,
      source_size_bytes: source.size,
    };
  } catch {
    return {
      source_mtime_ms: null,
      source_size_bytes: null,
    };
  }
}

// Structured warn to stderr, mirroring the projection's telemetry convention
// (no new sinks): an advisory write that fails must still be visible.
function emitStoreWarn(event, context, err) {
  process.stderr.write(
    `${JSON.stringify({
      level: "warn",
      event,
      context,
      error: err?.message ?? String(err),
      code: err?.code ?? undefined,
      ts: new Date().toISOString(),
    })}\n`,
  );
}

export function saveDispatchIndex(scope, jobs) {
  writeJsonAtomic(dispatchIndexPath(scope), {
    ...compactDispatchIndexForJobs(jobs),
    ...jobsSourceStat(scope),
  });
}

export function loadDispatchIndexReadOnly(scope) {
  if (!existsSync(dispatchIndexPath(scope))) {
    return {
      ok: false,
      reason: "missing_dispatch_index",
      jobs: null,
    };
  }
  try {
    const parsed = JSON.parse(readFileSync(dispatchIndexPath(scope), "utf8"));
    if (!parsed || !Array.isArray(parsed.jobs)) {
      return {
        ok: false,
        reason: "invalid_dispatch_index",
        jobs: null,
      };
    }
    const source = jobsSourceStat(scope);
    if (
      parsed.source_mtime_ms !== null &&
      parsed.source_mtime_ms !== undefined &&
      source.source_mtime_ms !== null &&
      parsed.source_mtime_ms !== source.source_mtime_ms
    ) {
      return {
        ok: false,
        reason: "stale_dispatch_index",
        jobs: null,
      };
    }
    if (
      parsed.source_size_bytes !== null &&
      parsed.source_size_bytes !== undefined &&
      source.source_size_bytes !== null &&
      parsed.source_size_bytes !== source.source_size_bytes
    ) {
      return {
        ok: false,
        reason: "stale_dispatch_index",
        jobs: null,
      };
    }
    return {
      ok: true,
      reason: "dispatch_index",
      jobs: parsed.jobs,
    };
  } catch {
    return {
      ok: false,
      reason: "invalid_dispatch_index",
      jobs: null,
    };
  }
}

export function loadDispatchJobsReadOnly(scope, { parseSampleSink } = {}) {
  const indexed = loadDispatchIndexReadOnly(scope);
  if (indexed.ok) {
    return {
      jobs: indexed.jobs,
      dispatchIndexStatus: "hit",
      dispatchIndexReason: indexed.reason,
    };
  }
  // Full-parse fallback; canonical parse attribution replaces the retired TEMP log.
  const path = jobsPath(scope);
  const t0 = Date.now();
  const sizeBytes = existsSync(path) ? statSync(path).size : 0;
  const jobs = loadJobsReadOnly(scope);
  try {
    saveDispatchIndex(scope, jobs);
  } catch {
    // Rebuildable advisory index; the full catalog read remains authoritative.
  }
  // Emit parse attribution instead of the retired TEMP log.
  emitParseSampleIfLarge({
    path,
    sizeBytes,
    durationMs: Date.now() - t0,
    callerClass: "dispatch_jobs",
    sink: parseSampleSink,
  });
  return {
    jobs,
    dispatchIndexStatus: "fallback_full_jobs",
    dispatchIndexReason: indexed.reason,
  };
}

export function saveJobs(scope, jobs, { durable = false } = {}) {
  ensureWorkspaceConfigDir(scope);
  writeJsonAtomic(jobsPath(scope), { version: "1.0", jobs }, { durable });
  // Index is advisory and self-healing: loadDispatchIndexReadOnly rejects a
  // missing/unparseable/mtime-stale index and loadDispatchJobsReadOnly rebuilds
  // it from jobs.json. Letting its write throw here would surface as "the
  // mutation failed" to every caller *after* the canonical record already
  // changed, which is how a caller can undo a change that actually landed.
  try {
    saveDispatchIndex(scope, jobs);
  } catch (err) {
    emitStoreWarn(
      "dispatch_index_write_failed",
      { scope_id: scope.scope_id },
      err,
    );
  }
  // Projection is advisory — failure must never break the canonical write.
  try {
    upsertDueProjectionForScope(
      scope,
      jobs,
      jobsSourceStat(scope).source_mtime_ms,
    );
  } catch {
    /* advisory only; warn emitted inside upsertDueProjectionForScope */
  }
}

export function dispatchIdleObservationsPath() {
  return join(serviceRoot(), "dispatch-idle-observations.json");
}

// The daemon stamps every settled idle scope's "observed idle" liveness in one
// file per tick, so runtime.json changes only on a transition.
let idleObservationsCache = null;

function loadObservations(path) {
  let stat;
  try {
    stat = statSync(path);
  } catch {
    return null;
  }
  // Each atomic rewrite is a new inode, so ino catches same-mtime rewrites.
  const key = `${path}:${stat.ino}:${stat.mtimeMs}:${stat.size}`;
  if (idleObservationsCache?.key !== key) {
    idleObservationsCache = { key, value: readJsonIfExists(path, null) };
  }
  return idleObservationsCache.value;
}

// A stamp applies only while runtime.json still records that idle observation
// from the same daemon process, and only when it is newer.
function overlayDispatchIdleObservation(runtime, scopeId, path) {
  if (
    runtime?.last_dispatch_status !== "idle" ||
    runtime.last_dispatch_observed_reason !== "idle"
  ) {
    return runtime;
  }
  const observations = loadObservations(path);
  const observedAt = observations?.scopes?.[scopeId];
  if (
    typeof observedAt !== "string" ||
    Number(observations.daemon_pid) !== Number(runtime.daemon_pid) ||
    !(Date.parse(observedAt) > Date.parse(runtime.last_dispatch_observed_at))
  ) {
    return runtime;
  }
  return { ...runtime, last_dispatch_observed_at: observedAt };
}

export function loadRuntime(scope) {
  return overlayDispatchIdleObservation(
    readJsonIfExists(runtimePath(scope), null),
    scope.scope_id,
    dispatchIdleObservationsPath(),
  );
}

export function saveRuntime(scope, runtime) {
  ensureScopeRuntimeDirs(scope);
  writeJsonAtomic(runtimePath(scope), runtime);
}

// Reads never create scope dirs or scope.json; saveActiveRuns does.
export function loadActiveRuns(scope) {
  return loadActiveRunsReadOnly(scope);
}

// Opportunity #9: trusted variant for the reaper. A transient unreadable /
// corrupt active-runs.json must be distinguishable from a genuinely empty
// one — treating it as empty evicted every hang sample and restarted every
// hang timer. Missing file = trusted empty; unparseable = untrusted.
export function loadActiveRunsTrusted(scope) {
  const path = activeRunsPath(scope);
  if (!existsSync(path)) {
    return { version: "1.0", runs: {}, trusted: true };
  }
  let parsed = null;
  try {
    parsed = JSON.parse(readFileSync(path, "utf8"));
  } catch {
    parsed = null;
  }
  if (
    !parsed ||
    typeof parsed !== "object" ||
    typeof parsed.runs !== "object" ||
    Array.isArray(parsed.runs)
  ) {
    return { version: "1.0", runs: {}, trusted: false };
  }
  return { version: parsed.version || "1.0", runs: parsed.runs, trusted: true };
}

// Opportunity #9: per-run heartbeat file. The dispatcher exposes this path
// to the child as HELM_RUN_HEARTBEAT_PATH; any process that touches it is
// treated as alive by the reaper even when CPU and log signals are flat
// (e.g. an agent blocked on a long model call).
export function runHeartbeatPath(scope, runId) {
  return join(scopeRuntimeRoot(scope), "heartbeats", `${runId}.heartbeat`);
}

export function loadActiveRunsReadOnly(scope, { parseSampleSink } = {}) {
  const path = activeRunsPath(scope);
  const t0 = Date.now();
  const sizeBytes = existsSync(path) ? statSync(path).size : 0;
  const parsed = readJsonIfExists(path, {
    version: "1.0",
    runs: {},
  });
  emitParseSampleIfLarge({
    path,
    sizeBytes,
    durationMs: Date.now() - t0,
    callerClass: "active_runs",
    sink: parseSampleSink,
  });
  const runs = parsed?.runs; // a missing, null, non-object or array map reads as empty
  if (!runs || typeof runs !== "object" || Array.isArray(runs)) {
    return { version: "1.0", runs: {} };
  }
  return { version: parsed.version || "1.0", runs };
}

export function saveActiveRuns(scope, runs) {
  ensureScopeRuntimeDirs(scope);
  writeJsonAtomic(activeRunsPath(scope), { version: "1.0", runs });
}

export function setActiveRun(scope, jobId, entry) {
  const current = loadActiveRuns(scope);
  current.runs[jobId] = entry;
  saveActiveRuns(scope, current.runs);
}

export function clearActiveRun(scope, jobId) {
  const current = loadActiveRuns(scope);
  delete current.runs[jobId];
  saveActiveRuns(scope, current.runs);
}

export function loadReaperState(scope) {
  const parsed = readJsonIfExists(reaperStatePath(scope), {
    version: "1.0",
    samples: {},
  });
  if (
    !parsed ||
    typeof parsed !== "object" ||
    typeof parsed.samples !== "object" ||
    Array.isArray(parsed.samples)
  ) {
    return { version: "1.0", samples: {} };
  }
  return { version: parsed.version || "1.0", samples: parsed.samples };
}

export function saveReaperState(scope, samples) {
  ensureScopeRuntimeDirs(scope);
  writeJsonAtomic(reaperStatePath(scope), { version: "1.0", samples });
}

export function loadHeartbeatMeta(scope) {
  return readJsonIfExists(heartbeatMetaPath(scope), null);
}

export function saveHeartbeatMeta(scope, meta) {
  ensureScopeRuntimeDirs(scope);
  writeJsonAtomic(heartbeatMetaPath(scope), meta);
}

export function loadScopesRegistry() {
  ensureGlobalRuntimeDirs();
  const parsed = readJsonIfExists(scopesRegistryPath(), {
    version: "1.0",
    scopes: [],
  });
  if (!parsed || !Array.isArray(parsed.scopes))
    return { version: "1.0", scopes: [] };
  return parsed;
}

export function saveScopesRegistry(scopes) {
  ensureGlobalRuntimeDirs();
  writeJsonAtomic(scopesRegistryPath(), { version: "1.0", scopes });
}
