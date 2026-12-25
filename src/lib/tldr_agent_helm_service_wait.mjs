import { join } from "node:path";
import { HELM_LAUNCHD_LABELS } from "./tldr_agent_product_removal.mjs";
import { SOURCE_ROOT } from "./tldr_agent_source_plist.mjs";

// One budget for every service an install starts: the agent daemon, then Helm. Host load slowed
// good starts past 45 s, and a crash loop fails early, so the budget only bounds a silent hang.
export const SERVICE_SETTLE_MS = 180_000;
const HELM_SERVICE_POLL_INTERVAL_MS = 1_000;

// One activation: whether Helm already refused it, and its one settle budget, which starts at the
// first wait. Work run offTheClock (Helm's own update command) is not charged to the budget.
export function startActivation(now) {
  let deadline = null;
  return {
    helmRefused: false,
    settleLeftMs() {
      deadline ??= now() + SERVICE_SETTLE_MS;
      return Math.max(0, deadline - now());
    },
    async offTheClock(work) {
      const startedAt = now();
      const result = await work();
      if (deadline !== null) deadline += now() - startedAt;
      return result;
    },
  };
}

// True once launchd has started the job twice more with a failing exit since the first look.
export function createCrashLoopCheck() {
  let first = null;
  return (output) => {
    const runs = Number(/runs = (\d+)/u.exec(output)?.[1]);
    const exit = Number(/last exit code = (\d+)/u.exec(output)?.[1]);
    if (!Number.isInteger(runs)) return false;
    first ??= runs;
    return exit > 0 && runs - first >= 2;
  };
}

function helmServiceState(status, program) {
  const output = `${status?.stdout || ""}${status?.stderr || ""}`;
  const running =
    Number(status?.status ?? 1) === 0 &&
    /state = running\b/u.test(output) &&
    /pid = [1-9]\d*\b/u.test(output);
  const ready = running && program.every((path) => output.includes(path));
  return { output, running, ready };
}

async function waitForHelmService(
  { label, script },
  { commandRunner, nodePath, now, sleep, log, deadline },
) {
  const target = `gui/${process.getuid()}/${label}`;
  const program = [nodePath, join(SOURCE_ROOT, script)];
  const startedAt = now();
  const crashLooping = createCrashLoopCheck();
  for (let attempts = 1; ; attempts += 1) {
    const status = commandRunner("launchctl", ["print", target], {
      encoding: "utf8",
    });
    const { output, running, ready } = helmServiceState(status, program);
    if (ready) return { label, attempts, latency_ms: now() - startedAt };
    const crashed = !running && crashLooping(output);
    if (crashed || now() >= deadline) {
      log("error", "helm_service_start_timeout", {
        label,
        attempts,
        running,
        crashed,
        latency_ms: now() - startedAt,
      });
      throw new Error(
        `Helm launchd service ${label} ${crashed ? "keeps exiting" : "is not running from the active source and packaged Node"}`,
      );
    }
    // eslint-disable-next-line no-await-in-loop -- launchd restart polling is sequential.
    await sleep(HELM_SERVICE_POLL_INTERVAL_MS);
  }
}

// launchctl often reports a freshly bootstrapped service before the
// ThrottleInterval restart loop has settled, so the source lifecycle
// waits across the retained service window before accepting Helm.
export async function waitForHelmLaunchdServices({
  timeoutMs = SERVICE_SETTLE_MS,
  ...options
}) {
  const deadline = options.now() + timeoutMs;
  for (const service of HELM_LAUNCHD_LABELS) {
    // eslint-disable-next-line no-await-in-loop -- both services share one deadline.
    const waited = await waitForHelmService(service, { ...options, deadline });
    if (waited.attempts > 1) {
      options.log("info", "helm_service_start_waited", waited);
    }
  }
}

export const HELM_ACTIVE_RUNS_WAIT_MS = 10 * 60_000;
export const HELM_ACTIVE_RUNS_RETRY_MS = 15_000;

// Helm refuses while runs it launched are live, and on a busy host heartbeats start every few
// minutes, so one try keeps losing. A refusal changes nothing: wait and retry to a deadline.
const ACTIVE_RUNS = "active_runs_in_progress";
const mayWaitForRuns = (error, waited) =>
  error.refusal_code === ACTIVE_RUNS &&
  waited + HELM_ACTIVE_RUNS_RETRY_MS <= HELM_ACTIVE_RUNS_WAIT_MS;

function withWait(error, attempt, waited) {
  if (error.refusal_code === ACTIVE_RUNS && attempt > 1) {
    error.message += ` (still refused after waiting ${waited} ms)`;
  }
  return error;
}

export async function retryHelmActiveRunsRefusal({ run, now, sleep, log }) {
  const started = now();
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await run();
    } catch (error) {
      const waited = now() - started;
      if (!mayWaitForRuns(error, waited))
        throw withWait(error, attempt, waited);
      log("warn", "helm_service_update_waiting_for_runs", {
        attempt,
        retry_in_ms: HELM_ACTIVE_RUNS_RETRY_MS,
        remaining_ms: HELM_ACTIVE_RUNS_WAIT_MS - waited,
      });
      await sleep(HELM_ACTIVE_RUNS_RETRY_MS);
    }
  }
}
