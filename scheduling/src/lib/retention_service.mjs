// Opportunity #7 (reliability review 2026-06-11): scheduled retention/GC.
// Retention used to exist only as a manual CLI (`helm-tasks prune`) and even
// then covered only event/log files. Nothing bounded the SQLite runtime
// ledger (a row per run, forever) or the in-memory event caches. This service
// is the daemon-owned sweep for retained scheduler state.
import {
  existsSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  statSync,
  unlinkSync,
} from "node:fs";
import { join } from "node:path";
import { appendActivityEvent } from "./activity_stream.mjs";
import { eventsRoot, serviceRoot, workspacesRoot } from "./store.mjs";
import { writeJsonAtomic } from "./durable_file_io.mjs";
import { sweepHelmHome } from "./workspace_gc.mjs";
import { openDatabaseSync } from "./runtime_store.mjs";
import {
  DEFAULT_RETAIN_DAYS,
  pruneRuntimeLedgerForRetention,
} from "./retention_ledger.mjs";

export const RETENTION_INTERVAL_MS = 24 * 60 * 60 * 1000;
const SQLITE_BUSY = 5;

// A missing dir has nothing to prune; any other error (EACCES, ENOTDIR) fails
// the prune, as before, so a broken retention sweep is not reported as ok.
function listDir(dir) {
  try {
    return readdirSync(dir);
  } catch (err) {
    if (err?.code === "ENOENT") return [];
    throw err;
  }
}

// A job entry that is not a readable dir is skipped, as before.
function listJobDir(dir) {
  try {
    return readdirSync(dir);
  } catch {
    return [];
  }
}

function addCounts(total, counts) {
  for (const [name, count] of Object.entries(counts))
    total[name] = (total[name] || 0) + count;
}

// Deletes (dry run: only counts) each path whose stat the predicate keeps.
function prunePaths(paths, shouldPrune, dryRun) {
  let count = 0;
  let bytes = 0;
  for (const path of paths) {
    try {
      const stat = statSync(path);
      if (!shouldPrune(stat)) continue;
      if (!dryRun) unlinkSync(path);
      count += 1;
      bytes += stat.size;
    } catch {
      /* removed concurrently or inaccessible */
    }
  }
  return { count, bytes };
}

// Sorted "<hash>/logs/<job>" keys under workspaces/.
function runLogDirs(root) {
  return listDir(root)
    .flatMap((workspace) => {
      const logs = join(root, workspace, "logs");
      if (!existsSync(logs)) return []; // also a stray file under workspaces/
      return listDir(logs).map((job) => join(workspace, "logs", job));
    })
    .sort();
}

// Resumable: skips log dirs up to the `after` key and reports each finished
// one with what it deleted.
export function pruneOldData(
  retainDays,
  dryRun = false,
  { after = "", onProgress = () => {} } = {},
) {
  const cutoff = new Date(Date.now() - retainDays * 86400000);
  const cutoffDate = cutoff.toISOString().slice(0, 10);
  const total = { events_deleted: 0, log_files_deleted: 0, bytes_freed: 0 };
  const finish = (key, counts) => {
    addCounts(total, counts);
    onProgress(key, counts);
  };
  const eventFiles = listDir(eventsRoot())
    .filter((file) => file.endsWith(".jsonl"))
    .filter((file) => file.replace(".jsonl", "") < cutoffDate)
    .map((file) => join(eventsRoot(), file));
  const events = prunePaths(eventFiles, () => true, dryRun);
  finish(after, { events_deleted: events.count, bytes_freed: events.bytes });
  const root = workspacesRoot();
  for (const key of runLogDirs(root)) {
    if (key <= after) continue;
    const files = listJobDir(join(root, key)).map((f) => join(root, key, f));
    const logs = prunePaths(files, (stat) => stat.mtime < cutoff, dryRun);
    finish(key, { log_files_deleted: logs.count, bytes_freed: logs.bytes });
  }
  return total;
}

export function retentionStatePath() {
  return join(serviceRoot(), "retention-state.json");
}

export function readRetentionState() {
  const path = retentionStatePath();
  if (!existsSync(path)) return null;
  try {
    return JSON.parse(readFileSync(path, "utf8"));
  } catch {
    return null;
  }
}

export function shouldRunRetention({
  state = readRetentionState(),
  now = Date.now(),
  intervalMs = RETENTION_INTERVAL_MS,
} = {}) {
  const lastMs = state?.last_run_at ? Date.parse(state.last_run_at) : NaN;
  if (!Number.isFinite(lastMs)) return true;
  return now - lastMs >= intervalMs;
}

// One sweep at a time, also beside an orphan of a crashed daemon. The OS drops
// this lock when its process dies, so it cannot go stale. Null when held.
function acquireSweepLock() {
  mkdirSync(serviceRoot(), { recursive: true });
  const lock = openDatabaseSync(join(serviceRoot(), "retention-sweep.lock"));
  try {
    lock.exec("PRAGMA busy_timeout = 0; BEGIN EXCLUSIVE");
    return lock;
  } catch (err) {
    lock.close();
    if (err.errcode === SQLITE_BUSY) return null;
    throw err;
  }
}

export function runScheduledRetention(options = {}) {
  const lock = acquireSweepLock();
  if (!lock) return { ok: true, pending: true };
  try {
    // The sweep this process waited behind (or started beside) may be done.
    if (!shouldRunRetention({ now: options.now }))
      return { ok: true, skipped: "not_due" };
    return sweepRetention(options);
  } finally {
    lock.close();
  }
}

// A sweep saves its place in retention-state.json, so one that is killed
// continues in the next child. last_run_at moves only when a sweep completes.
const SWEEP_STEPS = ["logs", "ledger", "workspaces"];
const SAVE_INTERVAL_MS = 1000;

function sweepRetention({
  retainDays = DEFAULT_RETAIN_DAYS,
  now = Date.now(),
  home = undefined,
} = {}) {
  const startedAt = Date.now();
  const prior = readRetentionState();
  const sweep = {
    started_at: new Date(now).toISOString(),
    step: "logs",
    after: "",
    totals: {},
    ...(SWEEP_STEPS.includes(prior?.sweep?.step) ? prior.sweep : {}),
  };
  sweep.totals = { ...sweep.totals };
  const { totals } = sweep;
  let savedAt = Date.now();
  const save = () => {
    writeJsonAtomic(retentionStatePath(), {
      version: "1.0",
      last_run_at: prior?.last_run_at || null,
      retain_days: retainDays,
      sweep,
    });
    savedAt = Date.now();
  };
  const onProgress = (after, counts) => {
    sweep.after = after;
    addCounts(totals, counts);
    if (Date.now() - savedAt >= SAVE_INTERVAL_MS) save();
  };
  const enterStep = (step) => {
    sweep.step = step;
    sweep.after = "";
    save();
  };

  if (sweep.step === "logs") {
    pruneOldData(retainDays, false, { after: sweep.after, onProgress });
    enterStep("ledger");
  }
  if (sweep.step === "ledger") {
    addCounts(
      totals,
      pruneRuntimeLedgerForRetention({ home, retainDays, now }),
    );
    enterStep("workspaces");
  }
  const { skipped_reason: skippedReason } = sweepHelmHome({
    home,
    now,
    after: sweep.after,
    onProgress,
  });
  writeJsonAtomic(retentionStatePath(), {
    version: "1.0",
    last_run_at: new Date(now).toISOString(),
    retain_days: retainDays,
  });
  const summary = {
    ok: true,
    retain_days: retainDays,
    ...totals,
    workspace_gc_skipped: skippedReason,
    sweep_started_at: sweep.started_at,
    duration_ms: Date.now() - startedAt,
  };
  const { ok: _ok, ...data } = summary;
  appendActivityEvent({
    type: "retention_sweep_completed",
    level: "info",
    data,
  });
  return summary;
}
