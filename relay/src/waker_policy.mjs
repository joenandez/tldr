// Pure waker timing rules (design §7 as amended by §15 M2).
export const RECHECK_BASE_S = 120;
export const RECHECK_MAX_S = 600;
export const HOLD_S = 3600;
export const GRACE_S = 120;
export const HOURLY_CAP = 6;
export const HOUR_MS = 3600_000;

// attempts = calls made in this episode (>= 1): 120, 240, 480, then 600 s.
export const backoffSeconds = (attempts) =>
  Math.min(RECHECK_MAX_S, RECHECK_BASE_S * 2 ** Math.max(0, attempts - 1));

// Seconds until the next call after an ok / retry_after / malformed result.
export function retrySeconds(result, attempts) {
  const floor = backoffSeconds(attempts);
  return result.result === "retry_after" && result.seconds
    ? Math.max(result.seconds, floor)
    : floor;
}

// Ms to wait before another call fits under the per-host hourly cap (0 = now).
// calls: ascending call times (ms) within the last hour.
export function capWaitMs(calls, nowMs, cap = HOURLY_CAP) {
  const live = calls.filter((t) => t > nowMs - HOUR_MS);
  return live.length < cap ? 0 : live[live.length - cap] + HOUR_MS - nowMs;
}
