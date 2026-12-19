import { randomUUID } from "node:crypto";
import {
  linkSync,
  mkdirSync,
  readFileSync,
  renameSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { dirname, join } from "node:path";

import {
  isSameProcessAlive,
  processStartEvidence,
} from "./process_liveness.mjs";

// One Slack socket holder per agent home, whatever the status port or --lanes
// flags: a daemon takes this pid lock before it spawns a listener (AC-2). The
// record carries the start time, so a pid reused after a reboot reads as stale.

export function slackListenerLockPath(home) {
  return join(home, "slack", "listener.lock");
}

// The raw record (compared byte-for-byte on takeover) and its parsed holder.
function readLock(path) {
  let raw = null;
  try {
    raw = readFileSync(path, "utf8");
    return { raw, holder: JSON.parse(raw) };
  } catch {
    // A lock created this instant may not have its record written yet.
    const fresh =
      Date.now() - (statSync(path, { throwIfNoEntry: false })?.mtimeMs ?? 0) <
      5000;
    return { raw, holder: fresh ? { pid: null } : null };
  }
}

const MUTEX_STALE_MS = 30_000;
const ageMs = (path) =>
  Date.now() - (statSync(path, { throwIfNoEntry: false })?.mtimeMs ?? 0);
const readRaw = (path) => {
  try {
    return readFileSync(path, "utf8");
  } catch {
    return null;
  }
};

// Moves a file aside, then checks it is the one judged stale: a racer may
// have replaced it first. A rename moves a given file for one caller only.
// Returns false when it moved a racer's file, after putting it back. Used
// only to clear a takeover mutex left by a crash.
function takeStale(path, staleRaw) {
  const aside = `${path}.stale-${process.pid}-${randomUUID()}`;
  try {
    renameSync(path, aside);
  } catch (error) {
    if (error?.code === "ENOENT") return true;
    throw error;
  }
  try {
    if (readFileSync(aside, "utf8") === staleRaw) return true;
    try {
      linkSync(aside, path);
    } catch (error) {
      if (error?.code !== "EEXIST") throw error;
    }
    return false;
  } finally {
    rmSync(aside, { force: true });
  }
}

// Only the daemon holding the takeover mutex may remove a stale lock, so a
// stale lock has one taker however many daemons start at once (ca-zv4.61).
// The mutex is held for microseconds; one older than 30s was left by a crash.
function takeMutex(mutex, token) {
  if (tryCreate(mutex, token)) return true;
  const raw = readRaw(mutex);
  if (raw !== null && ageMs(mutex) < MUTEX_STALE_MS) return false;
  // Gone (released meanwhile: never read a missing file as stale) or left by a crash: create it.
  return (raw === null || takeStale(mutex, raw)) && tryCreate(mutex, token);
}

// Replaces the lock with `record` if it still holds the stale record, all under the mutex: the
// remove and the O_EXCL create are one step, so no taker removes a lock another daemon just created.
// A lock already gone is only created, never removed. True when this daemon now holds the lock.
function takeOverStaleLock(path, staleRaw, record) {
  const mutex = `${path}.takeover`;
  const token = randomUUID();
  if (!takeMutex(mutex, token)) return false;
  try {
    const raw = readRaw(path);
    if (raw !== null && raw !== staleRaw) return false;
    if (raw !== null) rmSync(path, { force: true });
    return tryCreate(path, record);
  } finally {
    if (readRaw(mutex) === token) rmSync(mutex, { force: true });
  }
}

function tryCreate(path, record) {
  try {
    writeFileSync(path, record, { flag: "wx" });
    return true;
  } catch (error) {
    if (error?.code !== "EEXIST") throw error;
    return false;
  }
}

const heldByOther = (holder, pid) =>
  Boolean(holder) &&
  holder.pid !== pid &&
  (holder.pid === null || isSameProcessAlive(holder.pid, holder.start_time));

export function acquireListenerLock(home, pid) {
  const path = slackListenerLockPath(home);
  mkdirSync(dirname(path), { recursive: true });
  const record = JSON.stringify({
    pid,
    start_time: processStartEvidence(pid).start_time,
  });
  if (tryCreate(path, record)) return { ok: true };
  const { raw, holder } = readLock(path);
  if (heldByOther(holder, pid)) return { ok: false, holder_pid: holder.pid };
  // Ours already, or its daemon is gone.
  const ok = holder?.pid === pid || takeOverStaleLock(path, raw, record);
  return { ok, holder_pid: null };
}

export const holdsListenerLock = (home, pid) =>
  readLock(slackListenerLockPath(home)).holder?.pid === pid;

export function releaseListenerLock(home, pid) {
  if (holdsListenerLock(home, pid))
    rmSync(slackListenerLockPath(home), { force: true });
}

// Logs a blocked lock once per blocked spell, not once per tick.
export function lockGate(home, pid, log) {
  let blocked = false;
  return () => {
    const lock = acquireListenerLock(home, pid);
    if (!lock.ok && !blocked)
      log({ event: "slack_listener_lock_held", status: "warn", result: lock });
    blocked = !lock.ok;
    return lock.ok;
  };
}

// A racing takeover can leave two holders; the one the lock no longer names
// stops its listener (ca-zv4.61).
export function keepIfLockHeld(home, pid, stop) {
  if (holdsListenerLock(home, pid)) return "running";
  stop("lock_lost");
  return "lock_lost";
}
