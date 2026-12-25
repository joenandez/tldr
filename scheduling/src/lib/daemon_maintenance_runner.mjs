// Runs maintenance children beside the ticks. On a saturated host a child needs
// longer than a whole phase timeout just to start (6-8 s measured at load 300),
// so a phase that waits for its child kills it before it does any work.
import { runDaemonMaintenanceChild } from "./daemon_child_commands.mjs";

// Bounds a hung child, not a slow one: a killed sweep resumes in the next child.
export const MAINTENANCE_CHILD_TIMEOUT_MS = 10 * 60 * 1000;

// A failed child starts again after this, not on every tick of a busy host.
export const MAINTENANCE_RETRY_MS = 5 * 60 * 1000;
// Lock-held results in a row before a sweep that never ends is a failure.
const MAX_LOCK_HELD = 3;

// A phase returns this when it learned nothing about its health this tick:
// runPhase then neither records a failure nor clears a quarantine.
export const PHASE_PENDING = Symbol("phase_pending");

// held: how many children in a row found another sweep holding the lock.
function resultOf(child, held) {
  if (child.ok && !held) return child.data?.result ?? null;
  if (held && held < MAX_LOCK_HELD) return PHASE_PENDING;
  const err = new Error(
    held
      ? "another maintenance sweep never ends"
      : child.error || "maintenance child failed",
  );
  if (held) err.code = "maintenance_lock_held";
  if (child.timed_out) err.code = "maintenance_child_timeout";
  throw err;
}

export function createMaintenanceRunner({
  schedulerScriptPath,
  daemonInstanceId,
  runChild = runDaemonMaintenanceChild,
  timeoutMs = MAINTENANCE_CHILD_TIMEOUT_MS,
  clock = Date.now,
}) {
  const slots = new Map();
  const retryAt = new Map();
  const lockHeld = new Map();
  const shutdown = new AbortController();
  const start = (command) => {
    const slot = { child: null };
    slot.finished = runChild({
      schedulerScriptPath,
      command,
      daemonInstanceId,
      signal: shutdown.signal,
      timeoutMs,
    })
      .catch((err) => ({ ok: false, error: err.message }))
      .then((child) => {
        slot.child = child;
      });
    slots.set(command, slot);
  };

  // One phase step: report the finished child's result (throws if it failed),
  // or start a child when one is due. Never waits for a child.
  const step = (command, isDue) => {
    const slot = slots.get(command);
    const stopped = shutdown.signal.aborted; // Stopped, not failed.
    const waiting = clock() < (retryAt.get(command) ?? 0);
    if (!stopped && !slot && !waiting && isDue()) start(command);
    if (stopped || !slot?.child) return PHASE_PENDING;
    const { child } = slot;
    slots.delete(command);
    const held = child.data?.result?.pending
      ? (lockHeld.get(command) ?? 0) + 1
      : 0;
    lockHeld.set(command, held);
    // A timed-out sweep made progress, so its successor continues at once.
    if (held || (!child.ok && !child.timed_out))
      retryAt.set(command, clock() + MAINTENANCE_RETRY_MS);
    return resultOf(child, held);
  };

  return {
    step,
    // `daemon run --once` has no next tick to report in: give the child waitMs,
    // then let the tick go on to dispatch while it runs.
    async stepAndWait(command, isDue, waitMs) {
      const result = step(command, isDue);
      const slot = slots.get(command);
      if (!slot) return result;
      let timer;
      const waited = new Promise((done) => {
        timer = setTimeout(done, waitMs);
      });
      await Promise.race([slot.finished, waited]);
      clearTimeout(timer);
      return step(command, () => false);
    },
    // Waits for every running child; returns the commands that failed, whose
    // next step() throws the failure.
    async drain() {
      await Promise.all([...slots.values()].map((slot) => slot.finished));
      return [...slots.keys()].filter((name) => !slots.get(name).child.ok);
    },
    // A running child would keep a stopped daemon's process alive.
    stop: () => shutdown.abort(new Error("daemon stopped")),
  };
}
