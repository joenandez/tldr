// The daemon.lock file mechanics: whole-or-nothing create, a snapshot to tell one lock file from its replacement,
// and a guarded compare-and-replace. Who may hold the lock is decided in state_root.mjs.
import crypto from "node:crypto";
import fs from "node:fs";

// A lock file that parses to no usable pid and is older than this is abandoned (zero-length after power loss, a torn
// write by an older daemon). Younger means a writer may still be mid-write: fail closed.
export const ABANDONED_LOCK_GRACE_MS = 1_000;
const GUARD_STALE_MS = 10_000; // a reclaim holds its guard for microseconds: older means its holder died
const GUARD_WAIT_MS = 1_000;

export const sleepSync = (ms) =>
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);

export function lockHeldError(message, pid) {
  const error = new Error(message);
  error.code = "DAEMON_LOCK_HELD";
  error.pid = pid;
  return error;
}

function parseLock(raw) {
  try {
    const lock = JSON.parse(raw);
    return Number.isInteger(lock?.pid) && lock.pid > 0 ? lock : null;
  } catch {
    return null; // unparseable: judged by age
  }
}

// The lock file as found: content plus inode, so a replacement is told from the file we judged. null: absent.
export function snapshotLock(lockPath) {
  try {
    const { ino } = fs.statSync(lockPath);
    const raw = fs.readFileSync(lockPath, "utf8");
    const { mtimeMs } = fs.statSync(lockPath);
    return { raw, ino, mtimeMs, lock: parseLock(raw) };
  } catch {
    return null;
  }
}

export const sameLock = (a, b) =>
  Boolean(a && b && a.ino === b.ino && a.raw === b.raw);

/**
 * Creates the lock with its whole content or not at all: the content is built first, written to a private file,
 * and link()ed into place, so no reader ever sees an empty or half-written daemon.lock. Returns false when a
 * lock already exists.
 */
export function linkLock(lockPath, content) {
  const tmp = `${lockPath}.${process.pid}.${crypto.randomBytes(4).toString("hex")}.tmp`;
  fs.writeFileSync(tmp, content, { mode: 0o600, flag: "wx" });
  try {
    fs.linkSync(tmp, lockPath);
    return true;
  } catch (err) {
    if (err.code === "EEXIST") return false;
    throw err;
  } finally {
    fs.rmSync(tmp, { force: true });
  }
}

function createGuard(guard) {
  try {
    fs.closeSync(fs.openSync(guard, "wx", 0o600));
    return true;
  } catch (err) {
    if (err.code === "EEXIST") return false;
    throw err;
  }
}

// shortcut: a guard older than GUARD_STALE_MS is removed unconditionally; two cleaners of one dead guard in the same
// microseconds could both enter.
function takeGuard(guard, lockPath) {
  const deadline = Date.now() + GUARD_WAIT_MS;
  while (!createGuard(guard)) {
    const age =
      Date.now() -
      (fs.statSync(guard, { throwIfNoEntry: false })?.mtimeMs ?? Date.now());
    if (age > GUARD_STALE_MS) fs.rmSync(guard, { force: true });
    else if (Date.now() >= deadline)
      throw lockHeldError(
        `another daemon is reclaiming "${lockPath}"; refusing to proceed`,
      );
    else sleepSync(10);
  }
}

/**
 * Replaces the lock we judged stale (`seen`) with ours, only if it is still that file. Reclaims are serialized by a
 * guard file and re-check under it, so two reclaimers can never each remove the other's fresh lock.
 * Returns false when the lock changed (judge again) or a fresh creator took the empty slot.
 */
export function replaceIfUnchanged(lockPath, seen, content) {
  const guard = `${lockPath}.reclaim`;
  takeGuard(guard, lockPath);
  try {
    if (!sameLock(seen, snapshotLock(lockPath))) return false;
    fs.rmSync(lockPath, { force: true });
    return linkLock(lockPath, content);
  } finally {
    fs.rmSync(guard, { force: true });
  }
}
