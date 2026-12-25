// Helm home garbage collection, run by the daily retention sweep.
// Scope prune removed registrations but left their workspaces/<hash>/ dirs
// (4,782 dirs, 3% live) and orphaned atomic-write temp files behind. Dead dirs
// are moved to a dated backup under the Helm home, never deleted: some hold
// old jobs.json or messages/ data.
import {
  existsSync,
  lstatSync,
  mkdirSync,
  readdirSync,
  renameSync,
  unlinkSync,
} from "node:fs";
import { basename, join } from "node:path";
import {
  helmHome,
  readJsonIfExists,
  resolveScope,
  scopeHash,
} from "./store.mjs";
import { runtimeStorePath } from "./runtime_store.mjs";
import { listScopeRegistryV2 } from "./scope_registry_v2.mjs";

// A dir touched within this window may belong to a scope being created now.
export const WORKSPACE_GC_MIN_IDLE_MS = 60 * 60 * 1000;
// A dir without scope.json that still holds jobs or runs (an init'd but
// unregistered scope) must be idle this long: its cwd is unknown.
export const WORKSPACE_GC_DATA_IDLE_MS = 7 * 24 * 60 * 60 * 1000;
const WORKSPACE_DATA_FILES = ["jobs.json", "active-runs.json"];
// writeJsonAtomic/writeTextAtomic write <file>.<pid>.<ms>.<hex>.tmp then
// rename; a crash between the two leaves the temp behind.
// Atomic writes finish in milliseconds; an older temp file is an orphan.
export const STALE_TEMP_AGE_MS = 10 * 60 * 1000;
const ATOMIC_TEMP_NAME = /\.\d+\.\d+\.[0-9a-f]+\.tmp$/;

function removeIfStale(path, now) {
  try {
    const stat = lstatSync(path);
    if (!stat.isFile() || now - stat.mtimeMs < STALE_TEMP_AGE_MS) return 0;
    unlinkSync(path);
    return 1;
  } catch {
    return 0; // Raced with its writer's own rename or cleanup.
  }
}

// Returns the number of temp files removed directly inside dir.
export function sweepStaleTemps(dir, now) {
  let entries;
  try {
    entries = readdirSync(dir);
  } catch {
    return 0;
  }
  return entries
    .filter((name) => ATOMIC_TEMP_NAME.test(name))
    .reduce(
      (removed, name) => removed + removeIfStale(join(dir, name), now),
      0,
    );
}

function referencedWorkspaceNames(home) {
  const names = new Set();
  const add = (entry) => {
    if (!entry?.scope_id) return;
    names.add(scopeHash(entry.scope_id));
    // Older registrations may predate realpath canonicalization.
    if (entry.cwd) names.add(scopeHash(resolveScope({ cwd: entry.cwd })));
  };
  const registryPath = join(home, "scopes.json");
  const legacy = readJsonIfExists(registryPath, null);
  // Fail closed: an unreadable registry must not make live dirs look dead.
  if (existsSync(registryPath) && !Array.isArray(legacy?.scopes)) {
    throw new Error("scopes.json unreadable");
  }
  for (const entry of legacy?.scopes || []) add(entry);
  if (existsSync(runtimeStorePath(home))) {
    for (const entry of listScopeRegistryV2({ home }).entries) add(entry);
  }
  return names;
}

// Newest mtime over the dir, its entries and their direct children: a run
// writing logs/<job>/ or heartbeats/ does not touch the top-level mtime.
function newestMtimeMs(path) {
  let newest = lstatSync(path).mtimeMs;
  for (const name of readdirSync(path)) {
    const child = join(path, name);
    const stat = lstatSync(child);
    newest = Math.max(newest, stat.mtimeMs);
    if (!stat.isDirectory()) continue;
    for (const inner of readdirSync(child)) {
      newest = Math.max(newest, lstatSync(join(child, inner)).mtimeMs);
    }
  }
  return newest;
}

function isDeadWorkspace(path, now) {
  if (!lstatSync(path).isDirectory()) return false;
  const meta = readJsonIfExists(join(path, "scope.json"), null);
  if (meta?.cwd && existsSync(meta.cwd)) return false;
  const holdsData =
    !meta && WORKSPACE_DATA_FILES.some((name) => existsSync(join(path, name)));
  const idleMs = holdsData
    ? WORKSPACE_GC_DATA_IDLE_MS
    : WORKSPACE_GC_MIN_IDLE_MS;
  return now - newestMtimeMs(path) >= idleMs;
}

function uniqueTarget(dir, name) {
  let target = join(dir, name);
  for (let i = 1; existsSync(target); i += 1)
    target = join(dir, `${name}.${i}`);
  return target;
}

function backupDirFor(home, now) {
  const day = new Date(now).toISOString().slice(0, 10);
  return join(home, "backups", `workspaces-gc-${day}`);
}

// Move one dead workspace dir to the backup, or sweep a live one's temps.
function collectWorkspace(path, { referenced, now, backupDir, result }) {
  try {
    // Judge deadness before sweeping temps: an unlink bumps the dir mtime.
    if (referenced.has(basename(path)) || !isDeadWorkspace(path, now)) {
      result.temps_removed += sweepStaleTemps(path, now);
      return;
    }
    mkdirSync(backupDir, { recursive: true });
    renameSync(path, uniqueTarget(backupDir, basename(path)));
    result.workspaces_moved += 1;
    result.backup_dir = backupDir;
  } catch {
    // Vanished or busy; the next sweep retries.
  }
}

// Resumable: skips workspace dirs up to the `after` name and reports each
// finished one with what it changed.
export function sweepHelmHome({
  home = helmHome(),
  now = Date.now(),
  after = "",
  onProgress = () => {},
} = {}) {
  const result = {
    workspaces_scanned: 0,
    workspaces_moved: 0,
    temps_removed: 0,
    backup_dir: null,
    skipped_reason: null,
  };
  for (const dir of [home, join(home, "service"), join(home, "daemon")]) {
    result.temps_removed += sweepStaleTemps(dir, now);
  }
  onProgress(after, { temps_removed: result.temps_removed });
  const root = join(home, "workspaces");
  if (!existsSync(root)) return result;
  let referenced;
  try {
    referenced = referencedWorkspaceNames(home);
  } catch (err) {
    result.skipped_reason = `registry_unreadable: ${err.message}`;
    return result;
  }
  const context = {
    referenced,
    now,
    backupDir: backupDirFor(home, now),
    result,
  };
  for (const name of readdirSync(root).sort()) {
    if (name <= after) continue;
    const { workspaces_moved: moved, temps_removed: temps } = result;
    result.workspaces_scanned += 1;
    collectWorkspace(join(root, name), context);
    onProgress(name, {
      workspaces_moved: result.workspaces_moved - moved,
      temps_removed: result.temps_removed - temps,
    });
  }
  return result;
}
