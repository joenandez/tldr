// acad-71: runs a job's schedule.next_work_check for `next-due --host-pause`: argv, no
// shell, parallel, bounded by a deadline from process start. Every failure is an
// error result (the plain slot), never a throw.
import { spawn } from "node:child_process";
import {
  checkKey,
  isRecord,
  isString,
  nextWorkCheckValid,
} from "./next_work_check.mjs";

// The host daemon calls `next-due --host-pause` with a 75 s timeout
// (subspace-alpha #2253 NEXT_WAKE_TIMEOUT) and pauses with next_wake_at null,
// never wake, on any timeout. So the checks must end well inside it.
const HOST_PAUSE_BUDGET_MS = 75_000;
// Scope reads and process startup under load, before and after the checks.
const HOST_PAUSE_MARGIN_MS = 25_000;
// Checks run in one parallel wave. The deadline counts from process start, so slow
// scope reads under load shorten the checks instead of pushing next-due past the call.
export const DEFAULT_TIMEOUT_MS = HOST_PAUSE_BUDGET_MS - HOST_PAUSE_MARGIN_MS;
// With less than this left, a check could not finish: use the plain slots.
const MIN_REMAINING_MS = 5_000;
const STDERR_TAIL_BYTES = 500;
// The check gets a small environment, not everything the daemon's caller holds.
const ENV_ALLOWLIST = [
  "PATH",
  "HOME",
  "USER",
  "LOGNAME",
  "LANG",
  "LC_ALL",
  "TZ",
  "TMPDIR",
];
// next_work_at is an ISO 8601 instant with Z or an offset.
const ISO_INSTANT =
  /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:\d{2})$/;
// After the check exits, how long a grandchild holding stdout may delay us.
const PIPE_GRACE_MS = 200;
const MAX_OUTPUT_BYTES = 1_000_000;

export function checkTimeoutMs() {
  const n = Number(process.env.HELM_NEXT_WORK_CHECK_TIMEOUT_MS);
  // The override can shorten the cap (tests), never lengthen it past the budget.
  return Number.isInteger(n) && n > 0
    ? Math.min(n, DEFAULT_TIMEOUT_MS)
    : DEFAULT_TIMEOUT_MS;
}

export const processStartMs = () => Date.now() - process.uptime() * 1000;

const checkEnv = (check) => ({
  ...Object.fromEntries(
    ENV_ALLOWLIST.filter((k) => process.env[k] !== undefined).map((k) => [
      k,
      process.env[k],
    ]),
  ),
  ...check.env,
});

// Last non-empty stdout line: { "next_work_at": <ISO string> | null }.
function parseOutput(stdout) {
  const line = stdout
    .split("\n")
    .map((l) => l.trim())
    .filter(Boolean)
    .pop();
  let parsed = null;
  try {
    parsed = JSON.parse(line);
  } catch {
    // reported below as unparsable
  }
  const at = parsed?.next_work_at;
  if (!isRecord(parsed) || at === undefined)
    return { error: "unparsable_output" };
  if (at === null) return { next_work_at: null };
  const ms = Date.parse(at);
  return isString(at) && ISO_INSTANT.test(at) && Number.isFinite(ms)
    ? { next_work_at: new Date(ms).toISOString() }
    : { error: "invalid_date" };
}

// Process groups of checks still running. A check never outlives next-due, even
// when next-due exits early (an error, process.exit) before a check settles.
const liveGroups = new Set();
let exitHandlerSet = false;
function killLiveGroups() {
  for (const pid of liveGroups) {
    try {
      process.kill(-pid, "SIGKILL");
    } catch {
      // already gone
    }
  }
}

// SIGKILL a check's whole process group (a TERM trap cannot stall us, grandchildren
// die with it). ESRCH (the group is already gone) is the normal case after a clean exit.
function killGroup(child) {
  try {
    process.kill(-child.pid, "SIGKILL");
  } catch {
    try {
      child.kill("SIGKILL");
    } catch {
      // already gone
    }
  }
}

// Ends the run once: stops the group, drops the pipes, resolves with the result.
function finisher(run, resolve) {
  return (result) => {
    if (run.done) return;
    run.done = true;
    clearTimeout(run.timer);
    const { child } = run;
    // Nothing a check started may outlive next-due, and a grandchild holding
    // a pipe must not keep it alive either.
    if (child?.pid) {
      killGroup(child);
      liveGroups.delete(child.pid);
    }
    child?.stdout?.destroy?.();
    child?.stderr?.destroy?.();
    child?.unref?.();
    resolve(
      result.error && run.errTail
        ? { ...result, stderr_tail: run.errTail }
        : result,
    );
  };
}

function listen(run, finish) {
  const { child } = run;
  // EMFILE/ENFILE: spawn returns a child without pipes; its 'error' follows.
  if (!child.stdout || !child.stderr) throw new Error("spawn without pipes");
  child.on("error", () => finish({ error: "spawn_error" }));
  child.stdout.on("data", (chunk) => {
    run.out += chunk;
    if (run.out.length > MAX_OUTPUT_BYTES)
      finish({ error: "output_too_large" });
  });
  child.stderr.on("data", (chunk) => {
    run.errTail = (run.errTail + chunk).slice(-STDERR_TAIL_BYTES);
  });
  const settle = (code) =>
    finish(code === 0 ? parseOutput(run.out) : { error: `exit_${code}` });
  child.on("close", settle);
  // 'close' waits for every holder of the pipe; after exit give it only a moment.
  // setImmediate: let the poll phase read what the exited check already wrote.
  child.on("exit", (code) =>
    setTimeout(() => setImmediate(() => settle(code)), PIPE_GRACE_MS),
  );
}

function runCheck({ check, cwd, limitMs }, spawnFn) {
  return new Promise((resolve) => {
    const run = { out: "", errTail: "", done: false, child: null, timer: null };
    const finish = finisher(run, resolve);
    run.timer = setTimeout(() => finish({ error: "timeout" }), limitMs);
    try {
      run.child = spawnFn(check.command, check.args, {
        cwd,
        env: checkEnv(check),
        stdio: ["ignore", "pipe", "pipe"],
        detached: true,
      });
      if (run.child.pid) liveGroups.add(run.child.pid);
      if (!exitHandlerSet) {
        exitHandlerSet = true;
        process.on("exit", killLiveGroups);
      }
      listen(run, finish);
    } catch {
      finish({ error: "spawn_error" });
    }
  });
}

// One candidate's result. Never throws: any surprise is that job's error result.
async function checkOne({ check, cwd, deadlineMs }, spawnFn) {
  const remainingMs = deadlineMs - Date.now();
  let result;
  try {
    if (!nextWorkCheckValid(check)) result = { error: "invalid_check" };
    else if (remainingMs < MIN_REMAINING_MS) result = { error: "budget" };
    else {
      const limitMs = Math.min(checkTimeoutMs(), remainingMs);
      result = await runCheck({ check, cwd, limitMs }, spawnFn);
    }
  } catch {
    result = { error: "check_failed" };
  }
  return result;
}

/** candidates = [{ scope_id, cwd, job }]; returns Map(checkKey -> { next_work_at } | { error }). Never throws.
 * A check that cannot run (invalid, no time left) is an error result: the plain slot.
 * One deadline (process start + the budget); each check gets what remains when it starts. */
export async function runNextWorkChecks(
  candidates,
  log,
  { startedAtMs = processStartMs(), spawnFn = spawn } = {},
) {
  const results = new Map();
  const deadlineMs = startedAtMs + DEFAULT_TIMEOUT_MS;
  await Promise.all(
    candidates.map(async ({ scope_id, cwd, job }) => {
      const started = Date.now();
      const result = await checkOne(
        { check: job?.schedule?.next_work_check, cwd, deadlineMs },
        spawnFn,
      );
      results.set(checkKey(scope_id, job?.id), result);
      try {
        log({
          status: "check",
          job_id: job?.id,
          scope: scope_id,
          outcome: result.error
            ? "failed"
            : result.next_work_at
              ? "work_at"
              : "no_work",
          ...(result.error ? { reason: result.error } : {}),
          ...(result.stderr_tail ? { stderr_tail: result.stderr_tail } : {}),
          latency_ms: Date.now() - started,
        });
      } catch {
        // a logging failure must not lose the result
      }
    }),
  );
  return results;
}
