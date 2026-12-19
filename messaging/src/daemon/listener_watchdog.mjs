// The daemon's check that its own listener still answers (acad-102). A process can outlive its
// listener: on a Boat sandbox restored from a snapshot the home directory is a lazy FUSE mount for
// the first seconds, a daemon that binds then listens on an inode of that mount, and the handover to
// the real disk (~18 s later) leaves the process alive, `ss` still listing it on the path, and every
// client getting ECONNREFUSED. The invariant: the daemon accepts connections, or it exits so its
// supervisor (systemd Restart=always) starts a fresh one.
//
// The only check is a connect to our own socket path, the way a client reaches us. A failed connect
// is not enough to exit on: a daemon starved of CPU also refuses (macOS answers a full accept queue
// with ECONNREFUSED, ac-uzvtr), and a restart under load makes load worse. So a refusal counts only
// when the event loop was healthy for the whole window since the previous probe, and only
// `deadAfter` such refusals in a row. Event-loop delay is the separator: a dead listener leaves the
// loop idle, a starved daemon cannot run its own timers on time. Three readings, the worst counts:
// the loop-delay histogram over the window, how late this probe's own timer fired, and how long
// its connect took to come back (the histogram alone misses a loop that runs back-to-back timers,
// which starves the histogram's own timer). A probe that times out, or a window with a stall,
// proves nothing and restarts the count. Watchdog (WatchdogSec + sd_notify) was
// weighed and left out: node has no sd_notify, launchd has no watchdog, and a ping gated on this
// same connect would be this check with a second platform dependency.
import net from "node:net";
import { monitorEventLoopDelay, performance } from "node:perf_hooks";

export const LISTENER_PROBE_INTERVAL_MS = 3_000;
// A connect that has not answered by now is inconclusive, not dead.
export const LISTENER_PROBE_TIMEOUT_MS = 1_000;
export const LISTENER_DEAD_AFTER_PROBES = 3;
// One window's worst loop delay at or under this counts as healthy. The daemon already warns at 1 s.
export const LISTENER_HEALTHY_LAG_MS = 500;
const LAG_RESOLUTION_MS = 20;
// Errors that say nothing listens on the path (never a busy listener, never a resource limit).
const DEAD_CODES = new Set(["ECONNREFUSED", "ENOENT", "ENOTSOCK"]);

/** One connect to `socketPath`. Resolves { ok: true } or { ok: false, code }; never rejects, never hangs past timeoutMs. */
export function probeListener(socketPath, timeoutMs) {
  return new Promise((resolve) => {
    const socket = net.connect({ path: socketPath });
    const done = (result) => {
      socket.destroy();
      resolve(result);
    };
    socket.setTimeout(timeoutMs, () => done({ ok: false, code: "ETIMEDOUT" }));
    socket.once("connect", () => done({ ok: true }));
    socket.once("error", (err) =>
      done({ ok: false, code: err.code ?? "EUNKNOWN" }),
    );
  });
}

/** Counts a refusal only from a healthy window; anything else restarts the count. Returns the new count. */
export function nextFailureCount(failures, { result, maxLagMs, healthyLagMs }) {
  if (result.ok) return 0;
  return DEAD_CODES.has(result.code) && maxLagMs <= healthyLagMs
    ? failures + 1
    : 0;
}

/**
 * Probes `socketPath` every intervalMs and calls onDead({ code, probes }) once, after `deadAfter`
 * confirmed refusals in a row. Returns { stop() }. Timers are unref'd: the watchdog never keeps a process alive.
 */
export function startListenerWatchdog({
  socketPath,
  logger,
  onDead,
  intervalMs = LISTENER_PROBE_INTERVAL_MS,
  timeoutMs = LISTENER_PROBE_TIMEOUT_MS,
  deadAfter = LISTENER_DEAD_AFTER_PROBES,
  healthyLagMs = LISTENER_HEALTHY_LAG_MS,
}) {
  const lag = monitorEventLoopDelay({ resolution: LAG_RESOLUTION_MS });
  lag.enable();
  let failures = 0;
  let stopped = false;
  let timer;
  let dueAt = 0;

  const pass = async () => {
    const startedAt = performance.now();
    const lateMs = startedAt - dueAt;
    const result = await probeListener(socketPath, timeoutMs);
    if (stopped) return;
    const maxLagMs = Math.round(
      Math.max(lag.max / 1e6, lateMs, performance.now() - startedAt),
    );
    lag.reset();
    const before = failures;
    failures = nextFailureCount(failures, { result, maxLagMs, healthyLagMs });
    const fields = {
      params: {
        code: result.code ?? null,
        consecutive: failures,
        max_lag_ms: maxLagMs,
      },
    };
    if (result.ok) {
      logger.debug({ event: "listener_probe", ...fields, status: "ok" });
      if (before > 0)
        logger.info({
          event: "listener_probe_recovered",
          ...fields,
          status: "ok",
        });
    } else if (failures > 0) {
      logger.warn({
        event: "listener_probe_refused",
        ...fields,
        status: "warn",
      });
    } else {
      // Not counted: a stall in the window, or an answer that is not a refusal. The reason is the lag/code pair.
      logger.debug({
        event: "listener_probe_inconclusive",
        ...fields,
        status: "skipped",
      });
    }
    if (failures >= deadAfter) {
      stopped = true;
      lag.disable();
      logger.error({ event: "listener_dead", ...fields, status: "exiting" });
      onDead({ code: result.code, probes: failures });
      return;
    }
    schedule();
  };

  function schedule() {
    dueAt = performance.now() + intervalMs;
    timer = setTimeout(pass, intervalMs);
    timer.unref();
  }

  lag.reset();
  schedule();
  return {
    stop() {
      stopped = true;
      clearTimeout(timer);
      lag.disable();
    },
  };
}
