// acad-53 (N8): `tasks next-due` tells a cloud host's daemon when Helm next
// needs the host, so the control plane can resume a stopped host for
// schedules. File-only (no systemctl, user bus or XDG): the host daemon runs
// outside the user session.
import { existsSync } from "node:fs";
import { output, fail } from "../lib/json_io.mjs";
import { isDue, heldNow, iso } from "../lib/held_release_core.mjs";
import { pendingProviderRuns } from "../lib/held_live_runs.mjs";
import { isSameProcessAlive } from "../lib/process_liveness.mjs";
import { nextHeldRetry } from "../lib/held_state.mjs";
import { computeInitialNextRun } from "../lib/schedule_eval.mjs";
import { listRegisteredScopesLegacy } from "../lib/scopes.mjs";
import {
  loadActiveRunsReadOnly,
  loadJobsReadOnly,
  resolveScope,
} from "../lib/store.mjs";
import { writeHostPauseReport } from "../lib/resume_window.mjs";
import { TASKS_COMMAND } from "../lib/helm_context.mjs";
import { checkKey, moveSlot } from "../lib/next_work_check.mjs";
import { runNextWorkChecks } from "../lib/next_work_check_run.mjs";

const JOBS_SHOWN = 5;

export const NEXT_DUE_HELP = {
  command: "next-due",
  summary:
    "Report when Helm next needs this host: the earliest upcoming job across every workspace, plus jobs running or due now.",
  usage: `${TASKS_COMMAND} next-due [--host-pause] [--json]`,
  required: [],
  options: [
    "--host-pause  Called by a host about to pause: records the pause so jobs missed while it is stopped run once on resume, and runs each job's schedule.next_work_check so a job with no work does not wake the host. Without it the command changes nothing and runs no check.",
    "--json  Print one JSON object.",
    "--pretty",
  ],
  examples: [
    {
      label: "before pausing a cloud host",
      command: `${TASKS_COMMAND} next-due --host-pause --json`,
    },
  ],
  notes: [
    "data.next_wake_at is always in the future, or null when no enabled job needs the host.",
    "data.running > 0 or data.due > 0 means Helm has work now: do not pause.",
  ],
};

// Every registered workspace still on disk. Only those the daemon would
// dispatch (legacyRegistryDispatchPlan) give due or upcoming jobs; live runs
// count everywhere, so a paused workspace's run-now still holds the host.
function registeredScopes() {
  return listRegisteredScopesLegacy()
    .filter((e) => existsSync(e.cwd))
    .map((e) => ({
      scope: resolveScope({ cwd: e.cwd }),
      dispatchable:
        e.quarantine_state !== "quarantined" &&
        (!e.dispatch_state || e.dispatch_state === "enabled"),
    }));
}

// A slot past end_at never runs (dispatch disables the job instead).
function slotOf(job, nowMs) {
  const slot = job.state.next_run_at || computeInitialNextRun(job, iso(nowMs));
  return Date.parse(slot) > Date.parse(job.schedule?.end_at || "")
    ? null
    : slot;
}

// A fired once-job is disabled, but its hold still releases (held_release_dispatch isRunnable).
const runnable = (job) =>
  Boolean(job?.state?.enabled) ||
  Boolean(job?.state?.held && job.schedule?.type === "once");

// A held job's own slot waits for its retry; a later slot of it still fires.
function isJobDue(job, nowMs) {
  const held = job.state.held;
  if (held && isDue(held, nowMs)) return true;
  const slot = job.state.enabled ? slotOf(job, nowMs) : null;
  const slotMs = Date.parse(slot || "");
  return slotMs <= nowMs && slotMs !== held?.slot;
}

function heldRetryMs(held, nowMs) {
  if (!held || isDue(held, nowMs)) return NaN;
  const retryMs = nextHeldRetry(held, nowMs);
  // A hold past its deadline expires instead of retrying: no wake for it.
  return Number.isFinite(held.deadline) && retryMs > held.deadline
    ? NaN
    : retryMs;
}

// check: { next_work_at } from the job's next_work_check, or undefined (no
// check, or it failed: the plain slot, fail open). Only a check that printed a
// valid null drops the slot; a mapping that fails keeps it (onFallback tells why).
function upcomingTimes(job, nowMs, { check, onFallback }) {
  const retryMs = heldRetryMs(job.state.held, nowMs);
  let slot = job.state.enabled ? slotOf(job, nowMs) : null;
  const workAtMs = Date.parse(check?.next_work_at || "");
  let checked = Boolean(check) && !check.error;
  if (slot && checked) {
    if (check.next_work_at === null) slot = null;
    else if (workAtMs > nowMs) {
      const moved = moveSlot(job, slot, workAtMs);
      if (moved.error) {
        checked = false;
        onFallback(job, moved.error);
      } else slot = moved.at;
    }
  }
  return [
    Number.isFinite(retryMs) && { at: iso(retryMs), kind: "held_retry" },
    slot &&
      Date.parse(slot) > nowMs && {
        at: iso(Date.parse(slot)),
        kind: "slot",
        ...(checked && { checked: true }),
      },
  ].filter(Boolean);
}

function idleJobs(scopes) {
  const running = new Set(
    scopes.flatMap(({ scope_id, runningIds }) =>
      runningIds.map((id) => checkKey(scope_id, id)),
    ),
  );
  const idle = scopes
    .filter((s) => s.dispatchable !== false)
    .flatMap(({ scope_id, cwd, jobs }) =>
      jobs
        .filter((job) => runnable(job))
        .filter((job) => !running.has(checkKey(scope_id, job.id)))
        .map((job) => ({ scope_id, cwd, job })),
    );
  return { running, idle };
}

/** Idle jobs that can wake the host on a slot and carry a next_work_check. */
export function checkCandidates(scopes, nowMs) {
  return idleJobs(scopes).idle.filter(
    ({ job }) =>
      job.schedule?.next_work_check && job.state.enabled && slotOf(job, nowMs),
  );
}

/** Pure: scopes = [{ scope_id, cwd, jobs, runningIds, dispatchable }]. Every
 * live run counts, whatever its job's state (a fired once-job, a run-now).
 * checks = Map(checkKey -> { next_work_at } | { error }) from runNextWorkChecks. */
export function nextDueFrom(
  scopes,
  nowMs,
  { checks = new Map(), onFallback = () => {} } = {},
) {
  const { running, idle } = idleJobs(scopes);
  const upcoming = idle
    .flatMap(({ scope_id, job }) =>
      upcomingTimes(job, nowMs, {
        check: checks.get(checkKey(scope_id, job.id)),
        onFallback: (j, reason) => onFallback(scope_id, j, reason),
      }).map((t) => ({
        scope_id,
        job_id: job.id,
        ...t,
      })),
    )
    .sort((a, b) => Date.parse(a.at) - Date.parse(b.at));
  return {
    next_wake_at: upcoming[0]?.at ?? null,
    running: running.size,
    due: idle.filter((e) => isJobDue(e.job, nowMs)).length,
    jobs: upcoming.slice(0, JOBS_SHOWN),
  };
}

// The reaper's rule: an active run whose process is gone is not running.
// Paused workspaces are never reaped, so a dead entry must not hold the host.
const liveRun = ([, entry]) =>
  !Number.isInteger(entry?.pid) ||
  isSameProcessAlive(entry.pid, entry.pid_start_time || null);

// Live runs as Helm itself counts them: active runs plus handed-off sessions.
const liveRunIds = (scope) => [
  ...Object.entries(loadActiveRunsReadOnly(scope).runs || {})
    .filter(liveRun)
    .map(([jobId]) => jobId),
  ...pendingProviderRuns(scope).map((marker) => marker.job_id),
];

function readScope({ scope, dispatchable }, nowMs) {
  const read = {
    scope,
    scope_id: scope.scope_id,
    cwd: scope.cwd,
    dispatchable,
    jobs: loadJobsReadOnly(scope),
    runningIds: liveRunIds(scope),
  };
  nextDueFrom([read], nowMs); // a job Helm cannot schedule throws here, per workspace
  return read;
}

function log(fields) {
  process.stderr.write(`${JSON.stringify({ event: "next_due", ...fields })}\n`);
}

// Best effort: without it the host still pauses; only catch-up is lost.
function writePauseReport(nowMs, data) {
  const { jobs: _shown, ...result } = data;
  try {
    writeHostPauseReport({ reported_at: iso(nowMs), ...result });
  } catch (err) {
    log({
      status: "warn",
      reason: "report_write_failed",
      error: String(err?.message || err),
    });
  }
}

// The checks take seconds: a run that started meanwhile must count as running.
function withFreshRuns(scopes) {
  return scopes.map((s) => {
    try {
      return { ...s, runningIds: liveRunIds(s.scope) };
    } catch {
      return s;
    }
  });
}

export async function runNextDue({ flags, pretty }) {
  const started = Date.now();
  const errors = [];
  try {
    const nowMs = heldNow();
    // One unreadable workspace must not blind the host to the others.
    let scopes = registeredScopes().flatMap((entry) => {
      try {
        return [readScope(entry, nowMs)];
      } catch (err) {
        errors.push({
          code: "scope_unreadable",
          message: `${entry.scope.cwd}: ${err?.message || err}`,
        });
        return [];
      }
    });
    const hostPause = Boolean(flags["host-pause"]);
    // The pause is on record before the checks run: if the host's call times out
    // during them, catch-up after the resume still knows about this pause.
    if (hostPause)
      writePauseReport(nowMs, {
        ...nextDueFrom(scopes, nowMs),
        scopes: scopes.length,
      });
    // Only a host about to pause pays for the checks; a plain call stays read-only and fast.
    const checks = hostPause
      ? await runNextWorkChecks(checkCandidates(scopes, nowMs), log)
      : new Map();
    if (checks.size) scopes = withFreshRuns(scopes);
    const data = {
      ...nextDueFrom(scopes, checks.size ? heldNow() : nowMs, {
        checks,
        onFallback: (scope_id, job, reason) =>
          log({
            status: "warn",
            reason: "check_slot_fallback",
            detail: reason,
            job_id: job.id,
            scope: scope_id,
          }),
      }),
      scopes: scopes.length,
    };
    if (hostPause) writePauseReport(nowMs, data);
    const { jobs: _shown, ...result } = data;
    log({ status: "ok", result, errors, latency_ms: Date.now() - started });
    output("next-due", true, data, errors, pretty);
  } catch (err) {
    log({
      status: "error",
      error: String(err?.message || err),
      stack: err?.stack,
    });
    fail(
      "next-due",
      "next_due_failed",
      String(err?.message || err),
      {},
      pretty,
    );
    process.exit(1);
  }
}
