// Canonical state root resolution, layout, and the exclusive daemon lock.
// the architecture contract §3, the state ownership contract "State root layout".

import fs from 'node:fs';
import path from 'node:path';

import { defaultReaders, lockHolderLive, lockIdentity } from '../protocol/daemon_identity.mjs';
import { ABANDONED_LOCK_GRACE_MS, lockHeldError, linkLock, replaceIfUnchanged, sameLock, sleepSync, snapshotLock } from './lock_file.mjs';
import { runtimeSocketPath } from '../protocol/daemon_socket_path.mjs';
import { assertStateRootCreatable, resolveStateRoot as resolveConfiguredStateRoot } from '../protocol/state_root_location.mjs';

// TIGHTBEAM_STATE_ROOT, else ~/.tldr-agents/tightbeam (Phase E). The daemon's
// --state-root flag is applied by its caller (bin/tightbeam-daemon).
export function resolveStateRoot() {
  return resolveConfiguredStateRoot();
}

export function statePaths(root) {
  return {
    root,
    db: path.join(root, 'tightbeam.db'),
    socket: path.join(root, 'tightbeam.sock'),
    // The tmpfs socket clients prefer (null off Linux or without /run/user/<uid>).
    runtimeSocket: runtimeSocketPath(root),
    lock: path.join(root, 'daemon.lock'),
    adminDir: path.join(root, 'admin'),
    adminNonce: path.join(root, 'admin', 'bootstrap.nonce'),
    runtimesDir: path.join(root, 'runtimes'),
    log: path.join(root, 'daemon.log'),
  };
}

/**
 * Creates <root>/, <root>/admin/, and <root>/runtimes/ at mode 0700
 * (owner-only), idempotently. Refuses (STATE_ROOT_MIGRATION_PENDING) to
 * create the default root while the legacy ~/.tightbeam is still a real
 * directory, so a daemon can never start a fresh database and identity
 * beside the live ones. A root that is a symlink to a directory is used as
 * is: mkdir -p and chmod both follow it.
 */
export function ensureStateRoot(root) {
  assertStateRootCreatable(root, { site: 'daemon.ensure_state_root' });
  fs.mkdirSync(root, { recursive: true, mode: 0o700 });
  fs.chmodSync(root, 0o700);
  const { adminDir, runtimesDir } = statePaths(root);
  fs.mkdirSync(adminDir, { recursive: true, mode: 0o700 });
  fs.chmodSync(adminDir, 0o700);
  fs.mkdirSync(runtimesDir, { recursive: true, mode: 0o700 });
  fs.chmodSync(runtimesDir, 0o700);
  return statePaths(root);
}

const RECHECK_MS = 50;
const MAX_ATTEMPTS = 8;

// Lock paths this process holds, shared by every copy of this module: a second acquire here is a live holder.
const held = (globalThis[Symbol.for('tightbeam.heldDaemonLocks')] ??= new Set());

/**
 * F7: after taking our lock, read it back and verify it records THIS process's pid; abort (fail closed) if
 * it does not, rather than proceed believing we hold a lock we may not hold alone.
 */
function verifyOwnLock(lockPath) {
  const recorded = snapshotLock(lockPath)?.lock;
  if (!recorded || recorded.pid !== process.pid) {
    throw lockHeldError(
      `lock file at "${lockPath}" no longer records this process after reclaim; another daemon may have won the race — refusing to proceed`,
      recorded && recorded.pid,
    );
  }
}

// One key per real root, so a symlinked alias cannot start a second daemon in this process.
function realLockKey(lockPath) {
  try {
    return path.join(fs.realpathSync(path.dirname(lockPath)), path.basename(lockPath));
  } catch {
    return path.resolve(lockPath);
  }
}

// 'live' | 'stale' | 'changed' (the file moved while judging: look again).
function judge(seen, { lockPath, root, readers, settle }) {
  // Own pid with no lock held here is left by an earlier run that had this pid; a live holder in this process is `held`.
  if (seen.lock) return seen.lock.pid === process.pid || !lockHolderLive(seen.lock, root, readers) ? 'stale' : 'live';
  // abs: a future mtime (clock stepped back) is not a write in progress.
  if (Math.abs(Date.now() - seen.mtimeMs) < ABANDONED_LOCK_GRACE_MS) return 'live';
  settle();
  return sameLock(seen, snapshotLock(lockPath)) ? 'stale' : 'changed';
}

function refusal(root, seen) {
  return lockHeldError(
    seen.lock
      ? `another tightbeam-daemon is already running for state root "${root}" (pid ${seen.lock.pid})`
      : `daemon.lock for state root "${root}" is unreadable and too new to call abandoned; refusing to proceed`,
    seen.lock?.pid,
  );
}

// One look at an existing lock: true when we replaced it, false to look again, throws when it is live.
function reclaim(ctx, content) {
  const seen = snapshotLock(ctx.lockPath);
  if (!seen) return false; // vanished since the create
  const verdict = judge(seen, ctx);
  if (verdict === 'live') throw refusal(ctx.root, seen);
  return verdict === 'stale' && replaceIfUnchanged(ctx.lockPath, seen, content);
}

/**
 * Acquires the exclusive per-state-root daemon lock (the architecture contract §3). The lock is replaced only when
 * its holder is proven not a live daemon for this root: a dead pid, a reused pid, a foreign boot, a pid left by
 * an earlier run of this process, or a lock file nobody finished writing. Anything unknown is live. A lock held by
 * this process is live. Returns { lockPath, release() }. `readers` injects the platform pid readers.
 */
export function acquireDaemonLock(root, { readers = defaultReaders, settle = () => sleepSync(RECHECK_MS) } = {}) {
  const ctx = { lockPath: statePaths(root).lock, root, readers, settle };
  const key = realLockKey(ctx.lockPath);
  const content = JSON.stringify({ pid: process.pid, started_at: new Date().toISOString(), ...lockIdentity(readers) });

  for (let attempt = 0; attempt < MAX_ATTEMPTS; attempt += 1) {
    if (held.has(key)) {
      throw lockHeldError(`another tightbeam-daemon is already running for state root "${root}" (pid ${process.pid}, this process)`, process.pid);
    }
    if (linkLock(ctx.lockPath, content) || reclaim(ctx, content)) {
      verifyOwnLock(ctx.lockPath);
      held.add(key);
      return { lockPath: ctx.lockPath, release: () => releaseLock(ctx.lockPath, key, content) };
    }
  }
  throw lockHeldError(`could not settle daemon.lock for state root "${root}" after ${MAX_ATTEMPTS} attempts; refusing to proceed`);
}

// Removes the lock only while it is still the one this process wrote: a loser of a reclaim race must not unlock the winner.
function releaseLock(lockPath, key, content) {
  held.delete(key);
  if (snapshotLock(lockPath)?.raw === content) fs.rmSync(lockPath, { force: true });
}
