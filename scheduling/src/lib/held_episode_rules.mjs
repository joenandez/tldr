// Notice episode rules (ac-jfv.330): how holds group into provider:reason episodes, and when an episode ends.
// A hold that expires at its slot's deadline and comes back next slot is the same limit, so an episode outlives its
// holds until the limit is really gone: a later success of a job it held, or its known reset passing. With no known
// reset it waits IDLE_CAP_MS for a hold to come back. Only a held job's success is proof: a job that fell back to
// another runtime succeeds while the limit stays.

import { knownReset } from "./held_state.mjs";

export const IDLE_CAP_MS = 24 * 60 * 60_000;

// Outage copy says "will retry until <deadline>"; limit copy says "resume at <until>", only for a reset still ahead (fgp.58).
const OUTAGE_REASONS = new Set([
  "provider_outage",
  "academy_directory_unavailable",
]);
const noticeTime = (h) =>
  OUTAGE_REASONS.has(h.reason) ? h.deadline : knownReset(h) ? h.until : null;

export function groupHolds(holds) {
  const groups = new Map();
  for (const h of holds) {
    const key = `${h.provider}:${h.reason}`;
    const g = groups.get(key) ?? {
      ...h,
      count: 0,
      until: null,
      scopes: [],
      jobs: [],
    };
    g.count += 1;
    if (h.job_key) g.jobs.push(h.job_key);
    if (h.scope_id && !g.scopes.includes(h.scope_id)) g.scopes.push(h.scope_id);
    const when = noticeTime(h);
    if (Number.isFinite(when)) g.until = Math.max(g.until ?? 0, when);
    groups.set(key, g);
  }
  return groups;
}

// The reset an episode waits out once its holds are gone: a usage limit's known reset, never an outage deadline.
const resetOf = (group) =>
  group.reason === "usage_limit" && Number.isFinite(group.until)
    ? group.until
    : null;

// While holds exist: remember the latest reset and the jobs held, and undo any idle mark. A hold back from idle
// may retry a permanent refusal once (a newer sender session may exist): notified_at still blocks a second notice.
// @returns true when changed
export function trackHeld(ep, group) {
  const reset = resetOf(group);
  const jobs = [...new Set([...(ep.jobs ?? []), ...group.jobs])].sort();
  const changed =
    ep.reset_at !== reset ||
    "idle_until" in ep ||
    jobs.length !== (ep.jobs ?? []).length;
  Object.assign(ep, { reset_at: reset, jobs });
  if ("idle_until" in ep) delete ep.unavailable;
  delete ep.idle_until;
  return changed;
}

// No holds now: "closed" once the limit is really gone, else "idle" (first tick without holds) or "kept".
// successes: "<scope_id>:<job_id>" -> latest successful run (ms).
export function settleIdle(ep, { now, successes }) {
  const ran = (ep.jobs ?? []).some(
    (job) => (successes[job] ?? -Infinity) >= ep.episode_started_at,
  );
  if (ran) return "closed";
  const marked = "idle_until" in ep;
  if (!marked)
    ep.idle_until = Number.isFinite(ep.reset_at)
      ? ep.reset_at
      : now + IDLE_CAP_MS;
  if (now >= ep.idle_until) return "closed";
  return marked ? "kept" : "idle";
}
