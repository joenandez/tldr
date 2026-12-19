/**
 * acad-53 (N8): daemon tick clock and once-only catch-up on hosts that pause.
 *
 * A cloud host's daemon runs `tasks next-due --host-pause` before it pauses;
 * that records the pause (daemon/host-pause.json). When Helm's next tick
 * comes after a gap that such a report announced, the gap is a resume
 * window: a default-policy job whose next slot fell inside it runs once (its
 * latest due slot) within 15 min of resume, with one summary skip for the
 * rest. Without a fresh pause report (a Mac that sleeps, a daemon restart)
 * Helm keeps today's skip-after-grace behaviour.
 */
import {
  existsSync,
  mkdirSync,
  readFileSync,
  renameSync,
  writeFileSync,
} from "node:fs";
import { dirname, join } from "node:path";
import { computeNextAfterRun } from "./schedule_eval.mjs";
import { helmHome, readJsonIfExists, writeJsonAtomic } from "./store.mjs";

// Ticks run every 10 s; a gap under a minute is a slow tick, not a stop.
export const RESUME_GAP_MS = 60_000;
// Catch-up applies only right after resume, never to a slot found days later.
export const CATCHUP_TTL_MS = 15 * 60_000;
// A pause report older than this before Helm's last tick was not this stop.
export const PAUSE_REPORT_MAX_AGE_MS = 5 * 60_000;
// Bound on slots walked to find the latest one (1m job over ~7 days).
const MAX_SLOT_WALK = 10_000;

export const daemonLastTickPath = () =>
  join(helmHome(), "daemon", "last-tick.ts");
export const hostPausePath = (home = helmHome()) =>
  join(home, "daemon", "host-pause.json");
export const resumeWindowPath = (home = helmHome()) =>
  join(home, "daemon", "resume-window.json");

export function writeHostPauseReport(report, home = helmHome()) {
  writeJsonAtomic(hostPausePath(home), report);
}

// A window whose catch-up period is still running at nowIso, else null.
const openAt = (window, nowIso) =>
  Date.parse(nowIso) <= Date.parse(window?.resumed_at || "") + CATCHUP_TTL_MS
    ? window
    : null;

/**
 * Pure: the window to record for a tick gap, or null. A gap is a stop only
 * when a pause report came shortly before or during it. A slow tick during
 * an open window's catch-up extends that window rather than replacing it.
 */
export function resumeWindowFor({
  prevTickIso,
  nowIso,
  pauseReportedAt,
  open,
}) {
  const prevMs = Date.parse(prevTickIso || "");
  const reported =
    Date.parse(pauseReportedAt || "") >= prevMs - PAUSE_REPORT_MAX_AGE_MS;
  if (!reported || !(Date.parse(nowIso || "") - prevMs > RESUME_GAP_MS))
    return null;
  return {
    down_since: openAt(open, nowIso)?.down_since ?? prevTickIso,
    resumed_at: nowIso,
  };
}

export function noteTickGap({ prevTickIso, nowIso, home = helmHome() }) {
  const window = resumeWindowFor({
    prevTickIso,
    nowIso,
    pauseReportedAt: readJsonIfExists(hostPausePath(home), null)?.reported_at,
    open: readResumeWindow(home),
  });
  if (!window) return null;
  writeJsonAtomic(resumeWindowPath(home), window);
  process.stderr.write(
    `${JSON.stringify({ event: "helm.resume_window", ...window })}\n`,
  );
  return window;
}

/** The daemon's tick_freshness phase: note a stop, then stamp this tick. */
export function writeDaemonLastTick() {
  const path = daemonLastTickPath();
  const tickIso = new Date().toISOString();
  try {
    const prevTickIso = existsSync(path) ? readFileSync(path, "utf8") : null;
    noteTickGap({ prevTickIso: prevTickIso?.trim(), nowIso: tickIso });
  } catch (err) {
    process.stderr.write(`helm daemon resume-window failed: ${err.message}\n`);
  }
  try {
    mkdirSync(dirname(path), { recursive: true });
    // Atomic: a power-off must not leave an empty previous tick behind.
    writeFileSync(`${path}.tmp`, tickIso, "utf8");
    renameSync(`${path}.tmp`, path);
  } catch (err) {
    process.stderr.write(
      `helm daemon last-tick write failed: ${err.message}\n`,
    );
  }
}

export function readResumeWindow(home) {
  try {
    const w = readJsonIfExists(resumeWindowPath(home ?? helmHome()), null);
    return w?.down_since && w?.resumed_at ? w : null;
  } catch {
    return null; // no usable Helm home (e.g. a pure unit test): no window
  }
}

/** True when a slot came due while Helm was down, and resume is recent. */
export function inResumeWindow(slotIso, window, nowMs) {
  const s = Date.parse(slotIso || "");
  const resumed = Date.parse(window?.resumed_at || "");
  return (
    s > Date.parse(window?.down_since || "") &&
    s <= resumed &&
    nowMs <= resumed + CATCHUP_TTL_MS
  );
}

function latestDueSlot(job, firstSlot, atMs) {
  const endMs = Date.parse(job.schedule?.end_at || "");
  let latest = firstSlot;
  for (let i = 0; i < MAX_SLOT_WALK; i += 1) {
    const next = computeNextAfterRun(job, latest, latest);
    const nextMs = Date.parse(next.next_run_at || "");
    if (!next.enabled || !(nextMs <= atMs) || nextMs > endMs) break;
    latest = next.next_run_at;
  }
  return latest;
}

// The job's next slot, when it is already past and not beyond end_at.
function missedSlot(job, atMs) {
  const slot = job.state?.enabled ? job.state.next_run_at : null;
  const ms = Date.parse(slot || "");
  return ms < atMs && !(ms > Date.parse(job.schedule?.end_at || ""))
    ? slot
    : null;
}

const usesDefaultPolicy = (schedule) =>
  !schedule?.missed_run_policy &&
  !Number.isInteger(schedule?.misfire_grace_sec);

/**
 * Evaluator hook: a dueScheduleSlots-shaped decision when a default-policy
 * job's next slot was missed while Helm was down on an enrolled host, else
 * null. An explicit missed-run policy or misfire grace keeps its meaning.
 */
export function caughtUp(job, atIso) {
  const atMs = Date.parse(atIso);
  const slot = usesDefaultPolicy(job.schedule) ? missedSlot(job, atMs) : null;
  if (!slot || !inResumeWindow(slot, readResumeWindow(), atMs)) return null;
  const latest = latestDueSlot(job, slot, atMs);
  const skipped =
    latest === slot
      ? []
      : [{ scheduled_at: slot, reason: "downtime_coalesced" }];
  return {
    due: true,
    slots: [latest],
    skipped,
    overflow: false,
    overflow_next: null,
  };
}
