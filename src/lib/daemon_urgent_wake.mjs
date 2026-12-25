import { statSync } from "node:fs";

import { userRouteSignalPath } from "../../messaging/src/protocol/user_route_signal.mjs";
import { tightbeamStateRootFor } from "./store.mjs";

const POLL_MS = 1000;
export const FALLBACK_MS = 30_000;

// Written by the Tightbeam daemon on every user-route delivery insert; we poll its stat key.
export const urgentWatermarkPath = (stateRoot = tightbeamStateRootFor()) =>
  userRouteSignalPath(stateRoot);

// An fs stat, no daemon request: a key that changes on every write, whatever the timestamp
// granularity (a coarse mtime repeats; an append grows the size; a replacing write, see
// user_route_signal.mjs, gets a new inode). null: no file yet, which is not a move.
export const watermarkKeyOf = (path) => {
  try {
    const { mtimeMs, size, ino } = statSync(path);
    return `${mtimeMs}:${size}:${ino}`;
  } catch {
    return null;
  }
};

// A tick that throws is logged, never ends the lane. Resolves what the tick returned.
async function runTick(tick, reason) {
  try {
    return await tick(reason);
  } catch (error) {
    process.stderr.write(
      `tldr daemon urgent wake tick failed: ${error?.message || error}\n`,
    );
    return undefined;
  }
}

// Why the lane ticks now, or null: the watermark moved, a probe is due, or the fallback period passed.
function wakeReason({ moved, probes, sinceTickMs, nowMs, fallbackMs }) {
  if (moved) return "watermark";
  if (probes.some((at) => nowMs >= at)) return "probe";
  return sinceTickMs >= fallbackMs ? "fallback" : null;
}

// One poll: stat the watermark, and tick when it moved, a probe is due, or the fallback period passed.
async function pollOnce(state, { tick, watermarkPath, fallbackMs, now }) {
  const current = watermarkKeyOf(watermarkPath);
  const reason = wakeReason({
    moved: current !== null && current !== state.seen,
    probes: state.probes,
    sinceTickMs: now() - state.lastTickAt,
    nowMs: now(),
    fallbackMs,
  });
  if (!reason) return;
  state.seen = current ?? state.seen;
  // A probe is not a fallback claim: the 30 s cadence goes on from the last one.
  if (reason !== "probe") state.lastTickAt = now();
  state.probes = state.probes.filter((at) => at > now()); // the due ones are served by this tick
  const wakes = [await runTick(tick, reason)].flat().filter((ms) => ms > 0);
  state.probes.push(...wakes.map((ms) => now() + ms));
}

// The wake shared by the four user-route lanes (Slack and email, answer and notice). Each `pollMs`
// it stats the watermark (a local stat, no daemon request); a move runs `tick("watermark")` at
// once, and with no move `tick("fallback")` runs at most once per `fallbackMs`, counted from the
// last tick's start. One tick at a time: the lane's next poll waits for it, and a move that lands
// during a tick is served right after it (the watermark seen is taken before the tick). A long
// answer send holds only its own lane, never a notice lane (each tier has its own consumer).
// A tick may return ms, one or several (daemon_retry_wake.mjs): one more tick, a "probe", runs at each, for
// a delivery it failed that becomes offerable before the fallback. Idle lanes never probe.
// Stop (or --once) waits for the tick in flight. `waitFn` and `now` are injectable for tests.
export function createWatermarkWakeLane({
  tick,
  once,
  isStopped,
  homeExists,
  home,
  waitFn,
  now = Date.now,
  pollMs = POLL_MS,
  fallbackMs = FALLBACK_MS,
  watermarkPath = urgentWatermarkPath(),
}) {
  return async () => {
    const state = {
      seen: watermarkKeyOf(watermarkPath),
      lastTickAt: -Infinity,
      probes: [],
    };
    do {
      // Yield a macrotask so an instant waitFn can never starve the other lanes.
      // eslint-disable-next-line no-await-in-loop -- once per poll.
      await new Promise((resolveYield) => setImmediate(resolveYield));
      // eslint-disable-next-line no-await-in-loop -- one tick at a time.
      await pollOnce(state, { tick, watermarkPath, fallbackMs, now });
      if (!once && !isStopped()) {
        // eslint-disable-next-line no-await-in-loop -- one cheap poll per cadence.
        await waitFn(pollMs);
      }
    } while (!once && !isStopped() && homeExists(home));
  };
}
