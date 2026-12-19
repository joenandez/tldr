// The claim a detach foreground hands to the worker it spawns (hook_detach.mjs).
// The foreground claims the per-session+verb lock, spawns the worker, then names
// the worker's pid as the owner; the worker adopts the claim on start. Under
// load the worker can adopt, run and release before the foreground names it
// (ac-jfv.277), so naming an owner succeeds only while the claim still holds
// the lock, and never replaces a later holder's owner.
import fs from "node:fs";
import path from "node:path";

import { ownerLockRelease, readBootstrapLockOwner } from "./bootstrap.mjs";

/**
 * Names `pid` as the owner of this claim's lock (atomic replace, so a liveness
 * check never reads half a file) and returns its release, or null when the
 * claim no longer holds the lock: its worker already released it, or a reclaim
 * moved it. The foreground names its worker; the worker adopts on start.
 *
 * The temp file lives in the lock dir, so the rename lands only in the dir it
 * was written to, and the check after the write means that dir is the claim's
 * own: a later holder's owner.json is never replaced. The check before the
 * write keeps us out of a later holder's dir except in the instant between the
 * two checks (there we remove our temp file again).
 */
export function recordOwner(lock, pid, claim) {
  // String(): an absent claim never matches, not even a lock with no readable owner.
  const held = () => readBootstrapLockOwner(lock)?.token === String(claim);
  const temp = path.join(lock, `owner.${process.pid}.tmp`);
  const ours =
    held() &&
    unlessGone(() => {
      fs.writeFileSync(
        temp,
        `${JSON.stringify({ pid, token: claim, started_at: new Date().toISOString() })}\n`,
        { mode: 0o600 },
      );
      return held();
    });
  if (!ours) {
    fs.rmSync(temp, { force: true });
    return null;
  }
  return unlessGone(() => {
    fs.renameSync(temp, path.join(lock, "owner.json"));
    return ownerLockRelease(lock, claim);
  });
}

/** `fn()`, or null when it hits ENOENT: the lock dir is gone, and the claim with it. */
function unlessGone(fn) {
  try {
    return fn();
  } catch (error) {
    if (error.code === "ENOENT") return null;
    throw error;
  }
}
